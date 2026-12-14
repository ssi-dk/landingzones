#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""SQLAlchemy persistence and query boundaries for Transfer Event monitoring."""

from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
import csv
import json
import math
import os
from socket import gethostname

from sqlalchemy import (
    Boolean,
    Column,
    Integer,
    MetaData,
    String,
    Table,
    Text,
    create_engine,
    case,
    func,
    inspect,
    or_,
    delete,
    select,
    text,
)
from sqlalchemy.dialects.postgresql import insert as postgres_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.engine import make_url

from landingzones.transfer_events import (
    EVENT_COLUMNS,
    EVENT_HEADER,
    ROUTE_HEARTBEAT_MARKER,
    UnsupportedEventSchema,
    event_from_tsv_row,
    new_identifier,
    utc_now_text,
)
from landingzones.transfer_definitions import (
    normalize_tags,
    normalize_tags_text,
    normalize_transfer_path,
)
from landingzones.operator_state import SOURCE_CHANGED


metadata = MetaData()

transfer_events = Table(
    "transfer_events",
    metadata,
    Column("ingestion_order", Integer, primary_key=True, autoincrement=True),
    Column("schema_version", String(8), nullable=False),
    Column("event_id", String(36), nullable=False, unique=True),
    Column("event_time_utc", String(40), nullable=False, index=True),
    Column("transfer_identifier", String(255), nullable=False, index=True),
    Column("system", String(255), nullable=False, index=True),
    Column("runtime_id", String(255), nullable=False, index=True),
    Column("execution_user", String(255), nullable=False, index=True),
    Column("run_id", String(36), nullable=True, index=True),
    Column("attempt_id", String(36), nullable=True, index=True),
    Column("run_name", String(255), nullable=True),
    Column("flow_group", String(255), nullable=True),
    Column("tags", Text, nullable=True),
    Column("origin_system", String(255), nullable=True),
    Column("entry_transfer_identifier", String(255), nullable=True),
    Column("created_at_utc", String(40), nullable=True),
    Column("directory", Text, nullable=True),
    Column("source_path", Text, nullable=True),
    Column("destination_path", Text, nullable=True),
    Column("status", String(32), nullable=False, index=True),
    Column("phase", String(32), nullable=False, index=True),
    Column("reason_code", String(64), nullable=True, index=True),
    Column("exit_code", Integer, nullable=True),
    Column("message", Text, nullable=True),
    Column("spool_id", String(255), nullable=False),
    Column("spool_offset", Integer, nullable=False),
    Column("ingested_at_utc", String(40), nullable=False),
    Column("ingestion_batch", String(36), nullable=False),
)

transfer_definitions = Table(
    "transfer_definitions",
    metadata,
    Column("runtime_id", String(255), primary_key=True),
    Column("transfer_identifier", String(255), primary_key=True),
    Column("system", String(255), primary_key=True, index=True),
    Column("execution_user", String(255), nullable=False, index=True),
    Column("source_path", Text, nullable=True),
    Column("destination_path", Text, nullable=True),
    Column("flow_group", String(255), nullable=True),
    Column("tags", Text, nullable=True),
    Column("frequency", String(255), nullable=True),
    Column("enabled", Boolean, nullable=False),
    Column("is_entry_point", Boolean, nullable=False),
    Column("is_end_point", Boolean, nullable=False),
    Column("synced_at_utc", String(40), nullable=False),
)

spool_checkpoints = Table(
    "spool_checkpoints",
    metadata,
    Column("spool_id", String(255), primary_key=True),
    Column("spool_path", Text, nullable=False),
    Column("byte_offset", Integer, nullable=False),
    Column("header", Text, nullable=False),
    Column("updated_at_utc", String(40), nullable=False),
    Column("ingestion_batch", String(36), nullable=False),
)


class UnsupportedDatabaseBackend(ValueError):
    """Raised for an unsupported monitoring database URL."""


class UnsupportedEventSpool(ValueError):
    """Raised when a live spool has an unsupported layout or event schema."""


@dataclass(frozen=True)
class IngestionResult:
    """Operator-visible result of one Event Spool ingestion pass."""

    spool_id: str
    inserted: int
    duplicates: int
    checkpoint_offset: int
    deferred_bytes: int
    ingestion_batch: str
    skipped: int = 0
    warnings: tuple = ()


def _create_engine(database_url):
    url = make_url(database_url)
    if url.drivername == "postgresql+psycopg":
        try:
            return create_engine(url, pool_pre_ping=True, connect_args={"connect_timeout": 10}, hide_parameters=True)
        except ImportError as exc:
            raise UnsupportedDatabaseBackend("PostgreSQL requires the monitoring-postgres extra") from exc
    if url.get_backend_name() != "sqlite":
        raise UnsupportedDatabaseBackend(
            "Monitoring requires a synchronous SQLite or postgresql+psycopg URL"
        )
    database_path = url.database
    if database_path and database_path != ":memory:" and not database_path.startswith("file:"):
        directory = os.path.dirname(os.path.abspath(database_path))
        if directory and not os.path.isdir(directory):
            os.makedirs(directory)
    return create_engine(database_url, connect_args={"timeout": 30})


def create_monitoring_schema(database_url):
    """Create the schema-version-1 monitoring tables."""
    engine = _create_engine(database_url)
    if engine.dialect.name == "postgresql":
        with engine.begin() as connection:
            connection.execute(text("SELECT pg_advisory_xact_lock(hashtextextended('landingzones-schema-v1', 0))"))
            metadata.create_all(connection)
    else:
        metadata.create_all(engine)
    return engine


def _read_spool_chunk(spool_path, checkpoint_offset):
    file_size = os.path.getsize(spool_path)
    with open(spool_path, "rb") as handle:
        header_bytes = handle.readline()
        if not header_bytes.endswith(b"\n"):
            return None, b"", 0, file_size
        try:
            header = header_bytes.rstrip(b"\r\n").decode("utf-8")
        except UnicodeDecodeError:
            raise UnsupportedEventSpool("Event Spool header is not UTF-8")
        if header != EVENT_HEADER:
            raise UnsupportedEventSpool(
                "unsupported Event Spool header; live ingestion requires schema version 1 or 2 columns"
            )
        header_offset = len(header_bytes)
        offset = checkpoint_offset or header_offset
        if offset < header_offset or offset > file_size:
            raise UnsupportedEventSpool(
                "Event Spool checkpoint is outside the current file; controlled cutover is required"
            )
        handle.seek(offset)
        pending = handle.read()

    final_newline = pending.rfind(b"\n")
    if final_newline < 0:
        complete = b""
        deferred = pending
    else:
        complete = pending[: final_newline + 1]
        deferred = pending[final_newline + 1 :]
    return header, complete, offset, len(deferred)


def _spool_line_number_at_offset(spool_path, offset):
    """Return the one-based line number that starts at a byte offset."""
    newline_count = 0
    remaining = offset
    with open(spool_path, "rb") as handle:
        while remaining:
            chunk = handle.read(min(1024 * 1024, remaining))
            if not chunk:
                break
            newline_count += chunk.count(b"\n")
            remaining -= len(chunk)
    return newline_count + 1


def ingest_event_spool(database_url, spool_path, spool_id=None):
    """Ingest complete spool rows and atomically advance the source checkpoint."""
    absolute_path = os.path.abspath(os.fspath(spool_path))
    engine = create_monitoring_schema(database_url)
    shared = engine.dialect.name == "postgresql"
    source_id = str(spool_id or (gethostname() + ':' + absolute_path if shared else absolute_path))
    insert = postgres_insert if shared else sqlite_insert
    batch_id = new_identifier()
    ingested_at = utc_now_text()

    with engine.begin() as connection:
        if shared:
            connection.execute(text("SELECT pg_advisory_xact_lock(hashtextextended(:spool, 1))"), {"spool": source_id})
        checkpoint = connection.execute(
            select(
                spool_checkpoints.c.byte_offset,
                spool_checkpoints.c.spool_path,
            ).where(
                spool_checkpoints.c.spool_id == source_id
            )
        ).mappings().one_or_none()
        if checkpoint is not None and checkpoint["spool_path"] != absolute_path:
            raise UnsupportedEventSpool(
                "Event Spool identity is already checkpointed for a different path"
            )
        header, complete, start_offset, deferred_bytes = _read_spool_chunk(
            absolute_path,
            checkpoint["byte_offset"] if checkpoint is not None else 0,
        )
        if header is None:
            return IngestionResult(
                spool_id=source_id,
                inserted=0,
                duplicates=0,
                checkpoint_offset=0,
                deferred_bytes=deferred_bytes,
                ingestion_batch=batch_id,
            )

        inserted = 0
        duplicates = 0
        skipped = 0
        warnings = []
        spool_offset = start_offset
        spool_line_number = _spool_line_number_at_offset(
            absolute_path,
            start_offset,
        )
        for raw_line_with_ending in complete.splitlines(keepends=True):
            raw_line = raw_line_with_ending.rstrip(b"\r\n")
            try:
                line = raw_line.decode("utf-8")
            except UnicodeDecodeError:
                warning = (
                    "skipped malformed Event Spool row at line {0}, "
                    "byte offset {1}: invalid UTF-8"
                ).format(spool_line_number, spool_offset)
            else:
                try:
                    event = event_from_tsv_row(line)
                except UnsupportedEventSchema as exc:
                    # Roll back this chunk and retain its checkpoint for an upgrade.
                    # Unknown contracts are not malformed rows safe to discard.
                    raise UnsupportedEventSpool(str(exc)) from exc
                except (ValueError, csv.Error) as exc:
                    warning = (
                        "skipped malformed Event Spool row at line {0}, "
                        "byte offset {1}: {2}"
                    ).format(spool_line_number, spool_offset, exc)
                else:
                    warning = None
            if warning is not None:
                skipped += 1
                warnings.append(warning)
                spool_offset += len(raw_line_with_ending)
                spool_line_number += 1
                continue
            event_values = asdict(event)
            event_values.update(
                {
                    "spool_id": source_id,
                    "spool_offset": spool_offset,
                    "ingested_at_utc": ingested_at,
                    "ingestion_batch": batch_id,
                }
            )
            statement = insert(transfer_events).values(**event_values)
            statement = statement.on_conflict_do_nothing(
                index_elements=[transfer_events.c.event_id]
            )
            result = connection.execute(statement)
            if result.rowcount:
                inserted += 1
            else:
                duplicates += 1
            spool_offset += len(raw_line_with_ending)
            spool_line_number += 1

        new_offset = start_offset + len(complete)
        checkpoint_values = {
            "spool_id": source_id,
            "spool_path": absolute_path,
            "byte_offset": new_offset,
            "header": EVENT_HEADER,
            "updated_at_utc": ingested_at,
            "ingestion_batch": batch_id,
        }
        checkpoint_statement = insert(spool_checkpoints).values(
            **checkpoint_values
        )
        checkpoint_statement = checkpoint_statement.on_conflict_do_update(
            index_elements=[spool_checkpoints.c.spool_id],
            set_={
                key: value
                for key, value in checkpoint_values.items()
                if key != "spool_id"
            },
        )
        connection.execute(checkpoint_statement)

    return IngestionResult(
        spool_id=source_id,
        inserted=inserted,
        duplicates=duplicates,
        checkpoint_offset=new_offset,
        deferred_bytes=deferred_bytes,
        ingestion_batch=batch_id,
        skipped=skipped,
        warnings=tuple(warnings),
    )


# Two missed 60-second report refreshes leave a measurement visible as historical.
FRESHNESS_SECONDS = 120


def _event_order():
    # UTC text without its final Z sorts whole seconds before fractional seconds.
    # Normalize trailing decimal zeros so ties retain the spool's insertion order.
    ts = transfer_events.c.event_time_utc
    return (
        func.substr(ts, 1, 19),
        func.rtrim(func.substr(ts, 21, 6), "0Z"),
        transfer_events.c.ingestion_order,
    )


def _activity_events(route_filters):
    """Load first/last telemetry per attempt for the index; retain all lifecycle events."""
    table = transfer_events.c
    # These keys are serialized by the native executor. Other producers' diagnostics
    # and unrecognized encodings still follow the ordinary, lossless event path.
    telemetry = case(
        (table.message.contains('"heartbeat":'), "heartbeat"),
        (table.message.contains('"progress":'), "progress"),
        else_="event",
    )
    sampled = (table.status == "started") & (telemetry != "event")
    partition = [table.run_id, table.runtime_id, table.system, table.transfer_identifier,
                 table.attempt_id, table.phase, telemetry]
    window = dict(partition_by=partition, order_by=_event_order(), rows=(None, None))
    bounds = select(
        func.first_value(table.ingestion_order).over(**window).label("first_id"),
        func.last_value(table.ingestion_order).over(**window).label("last_id"),
    ).where(sampled, *route_filters).cte("attempt_samples")
    selected = select(bounds.c.first_id).union(select(bounds.c.last_id))
    return select(*[table[column] for column in EVENT_COLUMNS]).where(
        or_(~sampled, table.ingestion_order.in_(selected)),
        or_(table.message.is_(None), ~table.message.contains(ROUTE_HEARTBEAT_MARKER, autoescape=True)),
        *route_filters,
    ).order_by(*_event_order())


def _message_fields(event):
    message = event["message"]
    if not message or not message.startswith("{"):
        return {}
    try:
        fields = json.loads(message)
    except (ValueError, RecursionError):
        return {}
    return fields if isinstance(fields, dict) else {}


def _reported_status(event, fields):
    status = event['status']
    if status == 'waiting' and event['phase'] == 'transfer':
        detail = fields.get('detail')
        if detail == 'Operator paused':
            return 'paused'
        if detail == 'Operator cancelled':
            return 'cancelled'
    return status


def _is_source_rescan(event, fields):
    return (event['status'] == 'waiting' and event['phase'] == 'transfer'
            and isinstance(fields.get('source_rescan'), dict))


def rescanned_attempts(events):
    return {(*_route_key(event), event['attempt_id']) for event in events
            if _is_source_rescan(event, _message_fields(event))}


def _progress_values(value):
    if not isinstance(value, dict):
        return None
    counts = {}
    for key in ("bytes_done", "bytes_total", "files_total"):
        number = value.get(key)
        if number is not None and (type(number) is not int or not 0 <= number <= 2**63 - 1):
            return None
        counts[key] = number
    if (counts["bytes_done"] is not None and counts["bytes_total"] is not None
            and counts["bytes_done"] > counts["bytes_total"]):
        return None
    for key in ("rate_bytes_per_second", "eta_seconds"):
        number = value.get(key)
        counts[key] = (number if type(number) in (float, int) and 0 <= number <= 2**63 - 1
                       and math.isfinite(number) else None)
    # Only the verified sample carries an elapsed copy time. Historical
    # throughput stays separate from the live sliding rate and ETA.
    seconds = value.get("copy_seconds")
    if (type(seconds) in (float, int) and 0 < seconds <= 2**63 - 1
            and counts["bytes_total"] and counts["bytes_done"] == counts["bytes_total"]):
        average = counts["bytes_total"] / seconds
        if math.isfinite(average):
            counts.update(copy_seconds=seconds, average_bytes_per_second=average)
    return counts


def _seconds_between(start, end):
    if not start:
        return None
    return max(0, int((end - _parse_event_time(start)).total_seconds()))


def _attempt_activity(events, now):
    """Project latest phase per route/request plus the ordered phase-attempt history."""
    routes = {}
    attempts = {}
    for event in events:
        fields = _message_fields(event)
        request = fields.get("request_id")
        route = (event["runtime_id"], event["transfer_identifier"], event["system"],
                 request if isinstance(request, str) else None)
        key = (*route, event["attempt_id"], event["phase"])
        stamp = event["event_time_utc"]
        rescanned = _is_source_rescan(event, fields)
        if rescanned and key in attempts:
            item = attempts[key]
            item.update(status='warning', source_changed=False, ended_at_utc=item['ended_at_utc'] or stamp)
            continue
        previous = routes.get(route)
        if previous and previous != key:
            prior = attempts[previous]
            prior["is_current"] = False
            if prior["ended_at_utc"] is None:
                prior["ended_at_utc"] = stamp
        if not event["attempt_id"]:
            routes.pop(route, None)
            continue
        routes[route] = key
        if key not in attempts:
            attempts[key] = dict(
                run_id=event["run_id"], runtime_id=route[0], transfer_identifier=route[1],
                system=event["system"], execution_user=event["execution_user"], flow_group=event["flow_group"],
                request_id=route[3], attempt_id=event["attempt_id"], phase=event["phase"],
                started_at_utc=stamp if event["status"] == "started" else None,
                ended_at_utc=None, last_heartbeat_at_utc=None,
                sampled_at_utc=None, progress=None,
            )
        item = attempts[key]
        item.update(is_current=True, status='warning' if rescanned else _reported_status(event, fields),
                    last_event_time_utc=stamp,
                    source_changed=event['status'] == 'failed' and event['phase'] == 'transfer'
                    and fields.get('detail', event['message']) in SOURCE_CHANGED)
        if event["status"] != "started":
            item["ended_at_utc"] = stamp
            continue
        if fields.get("heartbeat") is True:
            item["last_heartbeat_at_utc"] = stamp
        if event["phase"] == "transfer":
            values = _progress_values(fields.get("progress"))
            if values is not None:
                item["progress"] = values
                if values["bytes_done"] is not None:
                    item["sampled_at_utc"] = stamp

    for item in attempts.values():
        age = _seconds_between(item["last_event_time_utc"], now)
        sample_time = item["sampled_at_utc"]
        active = item["ended_at_utc"] is None and item["is_current"]
        if not active:
            observation = "ended"
        elif age >= FRESHNESS_SECONDS:
            observation = "stale"
        elif item["last_heartbeat_at_utc"] or sample_time:
            observation = "recent"
        else:
            observation = "last reported"
        item["observation"] = observation
        end = item["ended_at_utc"] or item["last_event_time_utc"]
        item["elapsed_seconds"] = _seconds_between(
            item["started_at_utc"], now if observation == "recent" else _parse_event_time(end)
        )
        if not sample_time:
            measurement = "unmeasured"
        elif not active:
            measurement = "historical"
        elif _seconds_between(sample_time, now) >= FRESHNESS_SECONDS:
            measurement = "stale"
        else:
            measurement = "recent"
        item["measurement"] = measurement
        if measurement != "recent" and item["progress"] is not None:
            item["progress"].update(rate_bytes_per_second=None, eta_seconds=None)
    transfers = {}
    for key, item in attempts.items():
        if item["phase"] == "transfer":
            transfers[key[:-2]] = item
    for route, key in routes.items():
        item = attempts[key]
        transfer = transfers.get(route)
        if transfer and item is not transfer:
            item["previous_payload"] = {
                "attempt_id": transfer["attempt_id"],
                "sampled_at_utc": transfer["sampled_at_utc"],
                "progress": transfer["progress"],
            }
    return list(attempts.values())


def query_run_detail(database_url, run_id, now=None):
    """Return one Transfer Run timeline ordered by event time."""
    engine = create_monitoring_schema(database_url)
    columns = [transfer_events.c[column] for column in EVENT_COLUMNS]
    statement = (
        select(*columns)
        .where(transfer_events.c.run_id == run_id)
        .order_by(*_event_order())
    )
    with engine.connect() as connection:
        timeline = [dict(row) for row in connection.execute(statement).mappings()]
    if not timeline:
        return None
    return {
        "run_id": run_id,
        "timeline": timeline,
        "attempts": _attempt_activity(timeline, now or datetime.now(timezone.utc)),
    }


def _definition_values(definition, synced_at):
    return {
        "runtime_id": definition.runtime_id,
        "transfer_identifier": definition.identifier,
        "system": definition.system,
        "execution_user": definition.user,
        "source_path": definition.source or None,
        "destination_path": definition.destination or None,
        "flow_group": definition.flow_group or None,
        "tags": normalize_tags_text(definition.tags) or None,
        "frequency": definition.frequency or None,
        "enabled": bool(definition.enabled),
        "is_entry_point": bool(definition.is_entry_point),
        "is_end_point": bool(definition.is_end_point),
        "synced_at_utc": synced_at,
    }


def sync_transfer_definitions(database_url, definitions, scope_runtime_ids=None, scope_system=None):
    """Synchronize current definitions, optionally within selected runtimes."""
    engine = create_monitoring_schema(database_url)
    insert = postgres_insert if engine.dialect.name == "postgresql" else sqlite_insert
    synced_at = utc_now_text()
    values = [_definition_values(definition, synced_at) for definition in definitions]
    definition_runtime_ids = set(value["runtime_id"] for value in values)
    if scope_runtime_ids is None:
        synchronized_runtime_ids = None
    else:
        synchronized_runtime_ids = sorted(
            definition_runtime_ids.union(scope_runtime_ids)
        )
    current_keys = {_route_key(value) for value in values}
    if scope_system and any(value['system'] != scope_system for value in values):
        raise ValueError('Transfer Definitions must belong to the selected system')

    with engine.begin() as connection:
        key_fields = inspect(connection).get_pk_constraint(transfer_definitions.name)['constrained_columns']
        existing_statement = select(
            transfer_definitions.c.runtime_id,
            transfer_definitions.c.system,
            transfer_definitions.c.transfer_identifier,
        )
        if scope_system:
            existing_statement = existing_statement.where(transfer_definitions.c.system == scope_system)
        if synchronized_runtime_ids is not None:
            if synchronized_runtime_ids:
                existing_statement = existing_statement.where(
                    transfer_definitions.c.runtime_id.in_(
                        synchronized_runtime_ids
                    )
                )
            else:
                existing_statement = None
        existing = (
            connection.execute(existing_statement)
            if existing_statement is not None
            else ()
        )
        for row in existing:
            key = (row.runtime_id, row.system, row.transfer_identifier)
            if key not in current_keys:
                connection.execute(
                    delete(transfer_definitions).where(
                        transfer_definitions.c.runtime_id == row.runtime_id,
                        transfer_definitions.c.system == row.system,
                        transfer_definitions.c.transfer_identifier
                        == row.transfer_identifier,
                    )
                )
        for definition_values in values:
            statement = insert(transfer_definitions).values(
                **definition_values
            )
            statement = statement.on_conflict_do_update(
                index_elements=key_fields,
                set_={
                    key: value
                    for key, value in definition_values.items()
                    if key not in key_fields
                },
                # A legacy SQLite key must never let one system overwrite another.
                where=transfer_definitions.c.system == definition_values['system'] if scope_system else None,
            )
            if connection.execute(statement).rowcount == 0:
                raise ValueError('Shared monitoring needs a database with system-scoped route keys')
    return len(values)


def _parse_event_time(value):
    if not value:
        return None
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def _transfer_paths_connect(source_path, destination_path):
    source = normalize_transfer_path(source_path, strip_wildcard=True)
    destination = normalize_transfer_path(destination_path)
    if not source or not destination:
        return False
    return (
        source == destination
        or source.split(":", 1)[-1] == destination.split(":", 1)[-1]
    )


AWAITING_DOWNSTREAM = "awaiting downstream observation"


def _route_key(row):
    return row['runtime_id'], row['system'], row['transfer_identifier']


def _downstream_routes(definition, definitions, native_runtime_ids):
    if definition is None or definition["is_end_point"] or not definition["destination_path"]:
        return set()
    key = _route_key(definition)
    def connected(candidate):
        if definition["runtime_id"] in native_runtime_ids:
            # Native flow_group identifies one connection. A handoff across
            # connections is proven only by the same configured local queue.
            destination = normalize_transfer_path(definition["destination_path"])
            return (destination.startswith("/")
                    and candidate["runtime_id"] == definition["runtime_id"]
                    and candidate["system"] == definition["system"]
                    and normalize_transfer_path(candidate["source_path"]) == destination)
        return ((not definition["flow_group"] or not candidate["flow_group"]
                 or definition["flow_group"] == candidate["flow_group"])
                and _transfer_paths_connect(candidate["source_path"], definition["destination_path"]))

    return {
        _route_key(candidate)
        for candidate in definitions
        if candidate["enabled"]
        and _route_key(candidate) != key
        and connected(candidate)
    }


def _run_state(events, status, definition, definitions, activity, native_runtime_ids):
    latest = events[-1]
    if status == "completed":
        downstream = _downstream_routes(definition, definitions, native_runtime_ids)
        if not downstream:
            return "completed"
        # Summarize the observed route. A linked worker may already be active
        # during upstream cleanup; its own activity record gives its phase.
        if any(row["ended_at_utc"] is None
               and _route_key(row) in downstream
               for row in activity):
            return "route completed"
        return AWAITING_DOWNSTREAM
    route_key = _route_key(latest)
    route_delivered = any(
        _route_key(event) == route_key
        and event["status"] in ("delivered", "completed")
        for event in events
    )
    if status == "failed":
        if latest["phase"] == "cleanup" and route_delivered:
            return "delivered with cleanup failed"
        if latest["phase"] == "submission" and route_delivered:
            return "delivered with submission failed"
        return "failed before delivery"
    if status == "delivered":
        return "delivered with cleanup pending"
    if status == "started":
        if latest["phase"] == "submission" and route_delivered:
            return "delivered with submission pending"
        return "in progress"
    return status


def _event_summary(events, definitions_by_key, definitions, now, native_runtime_ids, include_journey,
                   include_dashboard):
    latest = events[-1]
    definition = definitions_by_key.get(
        _route_key(latest)
    )
    status = _reported_status(latest, _message_fields(latest))
    activity = [row for row in _attempt_activity(events, now) if row["is_current"]]
    state = _run_state(events, status, definition, definitions, activity, native_runtime_ids)
    resolved = rescanned_attempts(events)
    latest_failure = next(
        (event for event in reversed(events) if event['status'] == 'failed'
         and (*_route_key(event), event['attempt_id']) not in resolved),
        None,
    )
    attempts = set(
        event["attempt_id"] for event in events if event["attempt_id"] is not None
    )
    age_candidates = [
        _parse_event_time(event["created_at_utc"] or event["event_time_utc"])
        for event in events
    ]
    age_candidates = [value for value in age_candidates if value is not None]
    if state == "completed" or not age_candidates:
        age_seconds = None
    else:
        age_seconds = max(
            0,
            int((now - min(age_candidates)).total_seconds()),
        )
    deliveries = {}
    for event in events:
        if event["status"] not in ("delivered", "completed"):
            continue
        key = (*_route_key(event), event["destination_path"])
        if key not in deliveries or event["status"] == "delivered":
            runtime, system, identifier, destination = key
            deliveries[key] = dict(runtime_id=runtime, system=system, transfer_identifier=identifier,
                                   destination_path=destination, delivered_at_utc=event["event_time_utc"])
    tags_value = latest["tags"]
    if not tags_value and definition is not None:
        tags_value = definition["tags"]
    summary = {
        "activity": activity,
        "source_rescan_warning": bool(resolved),
        "deliveries": list(deliveries.values()),
        "run_id": latest["run_id"],
        "run_name": latest["run_name"],
        "runtime_id": latest["runtime_id"],
        "system": latest["system"],
        "execution_user": latest["execution_user"],
        "transfer_identifier": latest["transfer_identifier"],
        "directory": latest["directory"],
        "current_status": status,
        "current_phase": (
            None if state in (AWAITING_DOWNSTREAM, "route completed", "paused", "cancelled") else latest["phase"]
        ),
        "last_event_phase": events[-1]["phase"],
        "enabled": definition["enabled"] if definition is not None else None,
        "flow_group": latest["flow_group"],
        "source_path": latest["source_path"] or (definition and definition["source_path"]),
        "destination_path": latest["destination_path"] or (definition and definition["destination_path"]),
        "tags": list(normalize_tags(tags_value)),
        "frequency": definition["frequency"] if definition is not None else None,
        "state": state,
        "last_event_time_utc": events[-1]["event_time_utc"],
        "completed_at_utc": latest["event_time_utc"] if state in ("completed", "route completed") else None,
        "issue_id": latest_failure["event_id"] if latest_failure is not None else None,
        "run_age_seconds": age_seconds,
        "age_seconds": age_seconds,
        "attempt_count": len(attempts) if attempts else None,
        "latest_failure_phase": (
            latest_failure["phase"] if latest_failure is not None else None
        ),
        "reason_code": (
            latest_failure["reason_code"] if latest_failure is not None else None
        ),
        "exit_code": (
            latest_failure["exit_code"] if latest_failure is not None else None
        ),
        "message": (
            latest_failure["message"] if latest_failure is not None else None
        ),
    }
    if include_dashboard:
        failures_since = now - timedelta(hours=48)
        summary['failures_last_48h'] = len({
            (*_route_key(event), event['attempt_id'] or event['event_id'])
            for event in events if event['status'] == 'failed'
            and failures_since <= _parse_event_time(event['event_time_utc']) <= now
        })
    recently_completed = (include_journey and state == 'completed'
                          and now - timedelta(hours=24) <= _parse_event_time(latest['event_time_utc']) <= now)
    if include_journey and (recently_completed or any(
        item['ended_at_utc'] is None and item['observation'] != 'stale' for item in activity
    )):
        stages = {}
        for event in events:
            stage = {
                field: event[field] for field in (
                    "runtime_id", "system", "transfer_identifier", "source_path", "destination_path",
                )
            }
            stage['status'] = _reported_status(event, _message_fields(event))
            stages[_route_key(event)] = stage
        summary["observed_stages"] = list(stages.values())
    return summary


def _never_observed_summary(definition):
    return {
        "activity": [],
        "source_rescan_warning": False,
        "deliveries": [],
        "run_id": None,
        "run_name": None,
        "runtime_id": definition["runtime_id"],
        "system": definition["system"],
        "execution_user": definition["execution_user"],
        "transfer_identifier": definition["transfer_identifier"],
        "directory": None,
        "current_status": None,
        "current_phase": None,
        "last_event_phase": None,
        "enabled": definition["enabled"],
        "flow_group": definition["flow_group"],
        "source_path": definition["source_path"],
        "destination_path": definition["destination_path"],
        "tags": list(normalize_tags(definition["tags"])),
        "frequency": definition["frequency"],
        "state": "configured but never observed",
        "last_event_time_utc": None,
        "completed_at_utc": None,
        "issue_id": None,
        "run_age_seconds": None,
        "age_seconds": None,
        "attempt_count": None,
        "latest_failure_phase": None,
        "reason_code": None,
        "exit_code": None,
        "message": None,
    }


def _summary_matches(
    summary,
    runtime_ids,
    systems,
    execution_users,
    transfer_identifiers,
    tags,
    states,
    reason_codes,
):
    exact_filters = (
        ("runtime_id", runtime_ids),
        ("system", systems),
        ("execution_user", execution_users),
        ("transfer_identifier", transfer_identifiers),
        ("state", states),
        ("reason_code", reason_codes),
    )
    for field_name, values in exact_filters:
        if values and summary[field_name] not in set(values):
            return False
    if tags and not set(normalize_tags(tags)).intersection(summary["tags"]):
        return False
    return True


def query_route_activity(database_url, runtime_id, system):
    """Last completed transfer and worker activity, independent of dashboard filters."""
    table = transfer_events.c
    connection = func.coalesce(func.nullif(table.flow_group, ''), table.transfer_identifier)
    stamp = func.rtrim(table.event_time_utc, 'Z')
    statement = select(connection, func.max(case((table.status == 'completed', stamp))),
                       func.max(stamp)).where(table.runtime_id == runtime_id, table.run_id.is_not(None))
    if system is not None:
        statement = statement.where(table.system == system)
    with create_monitoring_schema(database_url).connect() as db:
        return {name: (completed + 'Z' if completed else None, observed + 'Z')
                for name, completed, observed in db.execute(statement.group_by(connection))}


def query_route_definitions(database_url):
    engine = create_monitoring_schema(database_url)
    with engine.connect() as connection:
        return [dict(row) for row in connection.execute(select(transfer_definitions)).mappings()]


def query_route_heartbeats(database_url, *, runtime_ids=None, systems=None, transfer_identifiers=None,
                           latest=True):
    """Return the latest heartbeat per route or up to 100 recent results."""
    table = transfer_events.c
    fields = (table.runtime_id, table.system, table.transfer_identifier)
    filters = [field.in_(values) for field, values in zip(fields, (runtime_ids, systems, transfer_identifiers))
               if values]
    order = tuple(key.desc() for key in _event_order())
    rows = select(*fields, table.event_time_utc, table.status, table.message).where(
        table.message.contains(ROUTE_HEARTBEAT_MARKER, autoescape=True), *filters,
    )
    if latest:
        ranked = rows.add_columns(func.row_number().over(partition_by=fields, order_by=order).label('rank')).subquery()
        statement = select(ranked).where(ranked.c.rank == 1).order_by(
            ranked.c.system, ranked.c.runtime_id, ranked.c.transfer_identifier,
        )
    else:
        statement = rows.order_by(*order).limit(100)
    engine = create_monitoring_schema(database_url)
    with engine.connect() as connection:
        results = [dict(row) for row in connection.execute(statement).mappings()]
    for row in results:
        info = _message_fields(row)
        row.update(interval_seconds=info.get('interval_seconds'), detail=info.get('detail'),
                   status='passed' if row['status'] == 'completed' else 'failed')
        row.pop('message')
        row.pop('rank', None)
    return results


def query_run_summaries(
    database_url,
    runtime_ids=None,
    systems=None,
    execution_users=None,
    transfer_identifiers=None,
    tags=None,
    states=None,
    reason_codes=None,
    now=None,
    native_runtime_ids=(),
    include_journey=False,
    include_dashboard=False,
):
    """Query current Transfer Run state plus configured routes never observed."""
    engine = create_monitoring_schema(database_url)
    now_value = now or datetime.now(timezone.utc)
    table = transfer_events.c
    route_filters = [
        field.in_(values) for field, values in (
            (table.runtime_id, runtime_ids), (table.system, systems),
            (table.execution_user, execution_users), (table.transfer_identifier, transfer_identifiers),
        ) if values
    ]
    with engine.connect() as connection:
        definitions = [
            dict(row)
            for row in connection.execute(select(transfer_definitions)).mappings()
        ]
        events = [
            dict(row)
            for row in connection.execute(_activity_events(route_filters)).mappings()
        ]

    definitions_by_key = {
        _route_key(definition): definition
        for definition in definitions
    }
    observed_definition_keys = {_route_key(event) for event in events}
    grouped = {}
    for event in events:
        if event["run_id"] is None:
            group_key = ("route", *_route_key(event))
        else:
            group_key = ("run", event["run_id"])
        grouped.setdefault(group_key, []).append(event)

    summaries = [
        _event_summary(group_events, definitions_by_key, definitions, now_value, native_runtime_ids,
                       include_journey or include_dashboard, include_dashboard)
        for group_events in grouped.values()
    ]
    summaries.extend(
        _never_observed_summary(definition)
        for definition in definitions
        if _route_key(definition) not in observed_definition_keys
    )
    summaries = [
        summary
        for summary in summaries
        if _summary_matches(
            summary,
            runtime_ids,
            systems,
            execution_users,
            transfer_identifiers,
            tags,
            states,
            reason_codes,
        )
    ]
    summaries.sort(
        key=lambda summary: (
            _parse_event_time(summary["last_event_time_utc"]) or datetime.min.replace(tzinfo=timezone.utc),
            summary["runtime_id"],
            summary["transfer_identifier"],
        ),
        reverse=True,
    )
    return summaries
