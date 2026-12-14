#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""Integration tests for database-backed Transfer Event monitoring."""

from base64 import b64encode
import csv
import hashlib
from dataclasses import replace
from datetime import datetime, timedelta, timezone
import json
import os
import shutil
import subprocess
import uuid

import pytest

from landingzones import generate_cron_files as gcf
from landingzones.monitoring import (
    UnsupportedEventSpool,
    ingest_event_spool,
    query_run_detail,
    query_run_summaries,
    sync_transfer_definitions,
)
from landingzones.monitoring_service import MonitoringApplication
from landingzones.transfer_definitions import TransferDefinition
from landingzones.transfer_events import (
    EVENT_HEADER,
    create_transfer_event,
    event_to_tsv_row,
)


HAS_RSYNC = shutil.which("rsync") is not None
HAS_FLOCK = shutil.which("flock") is not None
HAS_UUIDGEN = shutil.which("uuidgen") is not None


def run_generated_transfer(
    tmp_path,
    transfer,
    env_overrides=None,
    config_overrides=None,
):
    """Execute one generated runtime against local source/destination fixtures."""
    managed_root = tmp_path / "managed"
    snapshot = gcf.config.snapshot_state()
    config_values = {
        "output_dir": str(tmp_path / "output"),
        "rit_managed_locations": {"server1": str(managed_root)},
        "rit_managed_folder_structure": {
            "sh_output": "scripts",
            "crontabs": "crontab.d",
            "log": "log",
            "flock": "flock",
        },
        "flock_paths": {"server1": shutil.which("flock") or "/usr/bin/flock"},
    }
    config_values.update(config_overrides or {})
    gcf.config.load_config(
        **config_values
    )
    try:
        script = gcf.generate_script_content(transfer)
    finally:
        gcf.config.restore_state(snapshot)
    script_path = tmp_path / "transfer.sh"
    script_path.write_text(script)
    script_path.chmod(0o755)
    environment = dict(os.environ)
    if env_overrides:
        environment.update(env_overrides)
    result = subprocess.run(
        [str(script_path)],
        cwd=str(tmp_path),
        env=environment,
        text=True,
        capture_output=True,
        check=False,
    )
    return result, managed_root


def test_ingestion_defers_partial_rows_and_replays_events_idempotently(tmp_path):
    """Checkpointed ingestion should consume complete events exactly once."""
    database_url = "sqlite:///{0}".format(tmp_path / "monitoring.sqlite")
    spool_path = tmp_path / "events.tsv"
    run_id = str(uuid.uuid4())
    attempt_id = str(uuid.uuid4())
    started = create_transfer_event(
        transfer_identifier="stage_lab",
        system="server1",
        runtime_id="server1_prod.user1",
        execution_user="user1",
        status="started",
        phase="transfer",
        run_id=run_id,
        attempt_id=attempt_id,
    )
    delivered = create_transfer_event(
        transfer_identifier="stage_lab",
        system="server1",
        runtime_id="server1_prod.user1",
        execution_user="user1",
        status="delivered",
        phase="promotion",
        run_id=run_id,
        attempt_id=attempt_id,
    )
    spool_path.write_text(
        EVENT_HEADER
        + "\n"
        + event_to_tsv_row(started)
        + "\n"
        + event_to_tsv_row(delivered)
    )

    first = ingest_event_spool(database_url, str(spool_path), spool_id="server1-spool")
    with spool_path.open("a") as handle:
        handle.write("\n")
    second = ingest_event_spool(database_url, str(spool_path), spool_id="server1-spool")
    replay = ingest_event_spool(database_url, str(spool_path), spool_id="replay-spool")
    detail = query_run_detail(database_url, run_id)

    assert first.inserted == 1
    assert first.deferred_bytes > 0
    assert second.inserted == 1
    assert second.deferred_bytes == 0
    assert replay.inserted == 0
    assert replay.duplicates == 2
    assert [event["status"] for event in detail["timeline"]] == [
        "started",
        "delivered",
    ]
    assert detail["timeline"][0]["message"] is None
    assert detail["timeline"][0]["exit_code"] is None


def test_ingestion_warns_skips_malformed_rows_and_advances_checkpoint(tmp_path):
    """One malformed row should not prevent later valid events from being ingested."""
    database_url = "sqlite:///{0}".format(tmp_path / "monitoring.sqlite")
    spool_path = tmp_path / "events.tsv"
    valid_event = create_transfer_event(
        transfer_identifier="stage_lab",
        system="server1",
        runtime_id="server1_prod.user1",
        execution_user="user1",
        status="started",
        phase="transfer",
        run_id=str(uuid.uuid4()),
        attempt_id=str(uuid.uuid4()),
    )
    malformed_row = "\t".join(["legacy"] * 15)
    spool_path.write_text(
        EVENT_HEADER
        + "\n"
        + event_to_tsv_row(valid_event)
        + "\n"
        + malformed_row
        + "\n"
        + event_to_tsv_row(valid_event)
        + "\n"
    )

    result = ingest_event_spool(database_url, str(spool_path))
    replay = ingest_event_spool(database_url, str(spool_path))

    assert result.inserted == 1
    assert result.skipped == 1
    assert len(result.warnings) == 1
    assert "line 3" in result.warnings[0]
    assert "15 columns; expected 23" in result.warnings[0]
    assert result.checkpoint_offset == spool_path.stat().st_size
    assert replay.skipped == 0
    assert replay.warnings == ()


def test_monitoring_keeps_definitions_separate_and_derives_current_run_state(tmp_path):
    """Expected routes and operational history should combine only at query time."""
    database_url = "sqlite:///{0}".format(tmp_path / "monitoring.sqlite")
    spool_path = tmp_path / "events.tsv"
    run_id = str(uuid.uuid4())
    attempt_id = str(uuid.uuid4())
    events = [
        create_transfer_event(
            transfer_identifier="stage_lab",
            system="server1",
            runtime_id="server1_prod.user1",
            execution_user="user1",
            status="started",
            phase="transfer",
            run_id=run_id,
            attempt_id=attempt_id,
            tags="lab,heartbeat",
        ),
        create_transfer_event(
            transfer_identifier="stage_lab",
            system="server1",
            runtime_id="server1_prod.user1",
            execution_user="user1",
            status="delivered",
            phase="promotion",
            run_id=run_id,
            attempt_id=attempt_id,
            tags="lab,heartbeat",
        ),
        create_transfer_event(
            transfer_identifier="stage_lab",
            system="server1",
            runtime_id="server1_prod.user1",
            execution_user="user1",
            status="failed",
            phase="cleanup",
            run_id=run_id,
            attempt_id=attempt_id,
            tags="lab,heartbeat",
            reason_code="permission_denied",
            message="source cleanup failed",
            directory="/source/alpha",
        ),
    ]
    spool_path.write_text(
        EVENT_HEADER
        + "\n"
        + "\n".join(event_to_tsv_row(event) for event in events)
        + "\n"
    )
    definitions = [
        TransferDefinition(
            identifier="stage_lab",
            runtime_id="server1_prod.user1",
            system="server1",
            user="user1",
            source="/source/*",
            destination="/staging/",
            tags=("heartbeat", "lab"),
        ),
        TransferDefinition(
            identifier="promote_lab",
            runtime_id="server1_prod.user1",
            system="server1",
            user="user1",
            source="/staging/*",
            destination="/final/",
            frequency="*/15 * * * *",
            tags=("lab",),
            enabled=False,
            is_end_point=True,
        ),
    ]

    sync_transfer_definitions(database_url, definitions)
    ingest_event_spool(database_url, str(spool_path))
    summaries = query_run_summaries(
        database_url,
        runtime_ids=["server1_prod.user1"],
        tags=["heartbeat"],
    )
    all_summaries = query_run_summaries(database_url)
    html_status, _, html_body = MonitoringApplication(database_url).respond(
        "/",
        "",
    )

    assert len(summaries) == 1
    assert summaries[0]["run_id"] == run_id
    assert summaries[0]["state"] == "delivered with cleanup failed"
    assert summaries[0]["attempt_count"] == 1
    assert summaries[0]["directory"] == "/source/alpha"
    assert summaries[0]["current_status"] == "failed"
    assert summaries[0]["current_phase"] == "cleanup"
    assert summaries[0]["latest_failure_phase"] == "cleanup"
    assert summaries[0]["reason_code"] == "permission_denied"
    assert summaries[0]["message"] == "source cleanup failed"
    assert [summary["state"] for summary in all_summaries] == [
        "delivered with cleanup failed",
        "configured but never observed",
    ]
    assert all_summaries[1]["frequency"] == "*/15 * * * *"
    assert all_summaries[1]["enabled"] is False
    assert html_status == 200
    assert "<th>Directory</th>" in html_body
    assert "<th>Progress / step</th>" in html_body
    assert "/source/alpha" in html_body
    assert "delivered with cleanup failed at cleanup" in html_body
    assert "cleanup: permission_denied" in html_body
    assert "source cleanup failed" in html_body


def test_run_summaries_default_to_most_recent_last_event(tmp_path):
    """The monitoring list should show the most recently active run first."""
    database_url = "sqlite:///{0}".format(tmp_path / "monitoring.sqlite")
    spool_path = tmp_path / "events.tsv"
    older_run_id = str(uuid.uuid4())
    newer_run_id = str(uuid.uuid4())
    events = [
        create_transfer_event(
            transfer_identifier="stage_lab",
            system="server1",
            runtime_id="server1_prod.user1",
            execution_user="user1",
            status="started",
            phase="transfer",
            run_id=older_run_id,
            attempt_id=str(uuid.uuid4()),
            event_time_utc="2026-07-27T09:00:00Z",
        ),
        create_transfer_event(
            transfer_identifier="stage_lab",
            system="server1",
            runtime_id="server1_prod.user1",
            execution_user="user1",
            status="started",
            phase="transfer",
            run_id=newer_run_id,
            attempt_id=str(uuid.uuid4()),
            event_time_utc="2026-07-27T11:00:00Z",
        ),
    ]
    spool_path.write_text(
        EVENT_HEADER
        + "\n"
        + "\n".join(event_to_tsv_row(event) for event in events)
        + "\n"
    )

    ingest_event_spool(database_url, str(spool_path))

    summaries = query_run_summaries(database_url)

    assert [summary["run_id"] for summary in summaries] == [
        newer_run_id,
        older_run_id,
    ]


def test_run_state_uses_route_delivery_flow_position_and_run_creation_age(tmp_path):
    """Cross-hop failures and unfinished age should reflect the whole run."""
    database_url = "sqlite:///{0}".format(tmp_path / "monitoring.sqlite")
    definitions = [
        TransferDefinition(
            identifier="stage_lab",
            runtime_id="server1_prod.user1",
            system="server1",
            user="user1",
            source="/source/*",
            destination="user2@server2:/staging/",
        ),
        TransferDefinition(
            identifier="promote_lab",
            runtime_id="server2_prod.user2",
            system="server2",
            user="user2",
            source="/staging/*",
            destination="/final/",
            is_end_point=True,
        ),
    ]
    between_hops_run_id = str(uuid.uuid4())
    failed_run_id = str(uuid.uuid4())
    failed_stage_attempt_id = str(uuid.uuid4())
    failed_promote_attempt_id = str(uuid.uuid4())
    created_at = "2026-07-25T12:00:00Z"
    events = [
        create_transfer_event(
            transfer_identifier="stage_lab",
            system="server1",
            runtime_id="server1_prod.user1",
            execution_user="user1",
            status="completed",
            phase="cleanup",
            run_id=between_hops_run_id,
            attempt_id=str(uuid.uuid4()),
            event_time_utc="2026-07-25T13:00:00Z",
            created_at_utc=created_at,
        ),
        create_transfer_event(
            transfer_identifier="stage_lab",
            system="server1",
            runtime_id="server1_prod.user1",
            execution_user="user1",
            status="completed",
            phase="cleanup",
            run_id=failed_run_id,
            attempt_id=failed_stage_attempt_id,
            event_time_utc="2026-07-25T14:00:00Z",
            created_at_utc=created_at,
        ),
        create_transfer_event(
            transfer_identifier="promote_lab",
            system="server2",
            runtime_id="server2_prod.user2",
            execution_user="user2",
            status="started",
            phase="transfer",
            run_id=failed_run_id,
            attempt_id=failed_promote_attempt_id,
            event_time_utc="2026-07-27T10:00:00Z",
            created_at_utc=created_at,
        ),
        create_transfer_event(
            transfer_identifier="promote_lab",
            system="server2",
            runtime_id="server2_prod.user2",
            execution_user="user2",
            status="failed",
            phase="transfer",
            run_id=failed_run_id,
            attempt_id=failed_promote_attempt_id,
            event_time_utc="2026-07-27T11:00:00Z",
            created_at_utc=created_at,
            reason_code="rsync_failed",
        ),
    ]
    spool_path = tmp_path / "events.tsv"
    spool_path.write_text(
        EVENT_HEADER
        + "\n"
        + "\n".join(event_to_tsv_row(event) for event in events)
        + "\n"
    )

    sync_transfer_definitions(database_url, definitions)
    ingest_event_spool(database_url, str(spool_path))
    summaries = {
        summary["run_id"]: summary
        for summary in query_run_summaries(
            database_url,
            now=datetime(2026, 7, 27, 12, 0, tzinfo=timezone.utc),
        )
    }

    between = summaries[between_hops_run_id]
    assert between["state"] == "awaiting downstream observation"
    assert between["current_phase"] is None and between["current_status"] == "completed"
    assert between["last_event_phase"] == "cleanup"
    assert between["run_age_seconds"] == between["age_seconds"] == 172800
    assert summaries[failed_run_id]["state"] == "failed before delivery"
    assert summaries[failed_run_id]["latest_failure_phase"] == "transfer"
    assert summaries[failed_run_id]["age_seconds"] == 172800


def test_full_definition_sync_removes_routes_no_longer_configured(tmp_path):
    """A full catalog refresh should not retain stale current definitions."""
    database_url = "sqlite:///{0}".format(tmp_path / "monitoring.sqlite")
    retained = TransferDefinition(
        identifier="retained",
        runtime_id="server1_prod.user1",
        system="server1",
        user="user1",
        source="/source/retained/*",
        destination="/destination/retained/",
    )
    removed = TransferDefinition(
        identifier="removed",
        runtime_id="server2_prod.user2",
        system="server2",
        user="user2",
        source="/source/removed/*",
        destination="/destination/removed/",
    )

    sync_transfer_definitions(database_url, [retained, removed])
    sync_transfer_definitions(
        database_url,
        [],
        scope_runtime_ids=["server2_prod.user2"],
    )

    assert [
        summary["transfer_identifier"]
        for summary in query_run_summaries(database_url)
    ] == ["retained"]

    sync_transfer_definitions(database_url, [])

    assert query_run_summaries(database_url) == []


@pytest.mark.skipif(
    not (HAS_RSYNC and HAS_FLOCK and HAS_UUIDGEN),
    reason="requires rsync, flock, and uuidgen",
)
def test_generated_runtime_emits_one_ingestible_event_lifecycle(tmp_path):
    """Runtime and portable outputs should carry the same immutable event facts."""
    source_root = tmp_path / "source"
    destination_root = tmp_path / "destination"
    run_dir = source_root / "Run42"
    run_dir.mkdir(parents=True)
    destination_root.mkdir()
    (run_dir / "payload.txt").write_text("payload")
    transfer = {
        "identifiers": "stage_lab",
        "runtime_id": "server1_prod.user1",
        "system": "server1",
        "users": "user1",
        "source": str(source_root / "*"),
        "source_port": "",
        "destination": str(destination_root) + "/",
        "destination_port": "",
        "rsync_options": "",
        "io_nice": "",
        "log_file": str(tmp_path / "stage_lab.log"),
        "flock_file": str(tmp_path / "stage_lab.lock"),
        "frequency": "",
        "tags": "heartbeat,lab",
    }

    result, managed_root = run_generated_transfer(tmp_path, transfer)
    spool_path = managed_root / "log" / "Landing_Zone_server1.transfers.tsv"
    portable_path = (
        destination_root
        / "Run42"
        / ".landing_zones"
        / "landingzone-transfer-events.tsv"
    )
    with spool_path.open(newline="") as handle:
        spool_rows = list(csv.DictReader(handle, delimiter="\t"))
    with portable_path.open(newline="") as handle:
        portable_rows = list(csv.DictReader(handle, delimiter="\t"))
    database_url = "sqlite:///{0}".format(tmp_path / "monitoring.sqlite")
    ingest_event_spool(database_url, str(spool_path))
    summaries = query_run_summaries(database_url)

    assert result.returncode == 0, result.stderr
    assert spool_path.read_text().splitlines()[0] == EVENT_HEADER
    assert [row["status"] for row in spool_rows] == [
        "started",
        "delivered",
        "completed",
    ]
    assert [row["phase"] for row in spool_rows] == [
        "transfer",
        "promotion",
        "cleanup",
    ]
    assert len({row["event_id"] for row in spool_rows}) == 3
    assert len({row["run_id"] for row in spool_rows}) == 1
    assert len({row["attempt_id"] for row in spool_rows}) == 1
    assert [row["event_id"] for row in portable_rows] == [
        row["event_id"] for row in spool_rows
    ]
    assert portable_rows == spool_rows
    assert summaries[0]["state"] == "completed"
    assert summaries[0]["attempt_count"] == 1


@pytest.mark.skipif(
    not (HAS_FLOCK and HAS_UUIDGEN),
    reason="requires flock and uuidgen",
)
def test_generated_runtime_suppresses_unchanged_readiness_without_an_attempt(tmp_path):
    """Repeated polling should retain one waiting transition under a stable run ID."""
    source_root = tmp_path / "source"
    destination_root = tmp_path / "destination"
    run_dir = source_root / "RunWaiting"
    run_dir.mkdir(parents=True)
    destination_root.mkdir()
    (run_dir / "payload.txt").write_text("payload")
    transfer = {
        "identifiers": "stage_lab",
        "runtime_id": "server1_prod.user1",
        "system": "server1",
        "users": "user1",
        "source": str(source_root / "*"),
        "source_port": "",
        "destination": str(destination_root) + "/",
        "destination_port": "",
        "rsync_options": "",
        "io_nice": "",
        "log_file": str(tmp_path / "stage_lab.log"),
        "flock_file": str(tmp_path / "stage_lab.lock"),
        "frequency": "",
        "flow_group": "lab_flow",
        "is_entry_point": "TRUE",
        "readiness_policy": "stable_snapshot",
        "readiness_stable_observations": "3",
        "readiness_quiet_seconds": "0",
    }

    first, managed_root = run_generated_transfer(tmp_path, transfer)
    second, _ = run_generated_transfer(tmp_path, transfer)
    spool_path = managed_root / "log" / "Landing_Zone_server1.transfers.tsv"
    metadata_path = (
        run_dir / ".landing_zones" / "landingzone-run-metadata.tsv"
    )
    with spool_path.open(newline="") as handle:
        rows = list(csv.DictReader(handle, delimiter="\t"))

    assert first.returncode == 0, first.stderr
    assert second.returncode == 0, second.stderr
    assert len(rows) == 1
    assert rows[0]["status"] == "waiting"
    assert rows[0]["phase"] == "readiness"
    assert uuid.UUID(rows[0]["run_id"]).version == 4
    assert rows[0]["attempt_id"] == ""
    assert "run_id\t{0}".format(rows[0]["run_id"]) in metadata_path.read_text()
    assert not (destination_root / "RunWaiting").exists()


@pytest.mark.skipif(
    not (HAS_RSYNC and HAS_FLOCK and HAS_UUIDGEN),
    reason="requires rsync, flock, and uuidgen",
)
def test_cleanup_failure_recovers_without_retransferring_the_delivered_run(tmp_path):
    """Cleanup-only recovery should retain run identity and mint a new attempt."""
    source_root = tmp_path / "source"
    destination_root = tmp_path / "destination"
    run_dir = source_root / "RunCleanup"
    run_dir.mkdir(parents=True)
    destination_root.mkdir()
    (run_dir / "payload.txt").write_text("payload")
    transfer = {
        "identifiers": "stage_lab",
        "runtime_id": "server1_prod.user1",
        "system": "server1",
        "users": "user1",
        "source": str(source_root / "*"),
        "source_port": "",
        "destination": str(destination_root) + "/",
        "destination_port": "",
        "rsync_options": "",
        "io_nice": "",
        "log_file": str(tmp_path / "stage_lab.log"),
        "flock_file": str(tmp_path / "stage_lab.lock"),
        "frequency": "",
    }
    source_root.chmod(0o555)
    try:
        first, managed_root = run_generated_transfer(tmp_path, transfer)
        spool_path = managed_root / "log" / "Landing_Zone_server1.transfers.tsv"
        database_url = "sqlite:///{0}".format(tmp_path / "monitoring.sqlite")
        ingest_event_spool(database_url, str(spool_path))
        failed_summary = query_run_summaries(database_url)[0]

        assert first.returncode == 0, first.stderr
        assert failed_summary["state"] == "delivered with cleanup failed"
        assert run_dir.exists()
        assert not (run_dir / "payload.txt").exists()
        assert (run_dir / ".landing_zones").exists()

        (run_dir / "should-not-transfer.txt").write_text("cleanup only")
        source_root.chmod(0o755)
        second, _ = run_generated_transfer(tmp_path, transfer)
        ingest_event_spool(database_url, str(spool_path))
    finally:
        source_root.chmod(0o755)

    with spool_path.open(newline="") as handle:
        rows = list(csv.DictReader(handle, delimiter="\t"))
    destination_run = destination_root / "RunCleanup"

    assert second.returncode == 0, second.stderr
    assert [row["status"] for row in rows] == [
        "started",
        "delivered",
        "failed",
        "started",
        "completed",
    ]
    assert [row["phase"] for row in rows] == [
        "transfer",
        "promotion",
        "cleanup",
        "cleanup",
        "cleanup",
    ]
    assert len({row["run_id"] for row in rows}) == 1
    assert len({row["attempt_id"] for row in rows}) == 2
    assert run_dir.exists()
    assert (run_dir / "should-not-transfer.txt").read_text() == "cleanup only"
    assert (destination_run / "payload.txt").read_text() == "payload"
    assert not (destination_run / "should-not-transfer.txt").exists()
    assert query_run_summaries(database_url)[0]["state"] == "completed"


@pytest.mark.skipif(
    not (HAS_RSYNC and HAS_FLOCK and HAS_UUIDGEN),
    reason="requires rsync, flock, and uuidgen",
)
def test_source_cleanup_preserves_files_excluded_from_transfer(tmp_path):
    """Completion must not delete source files excluded by transfer options."""
    source_root = tmp_path / "source"
    destination_root = tmp_path / "destination"
    run_dir = source_root / "RunExcluded"
    run_dir.mkdir(parents=True)
    destination_root.mkdir()
    (run_dir / "payload.txt").write_text("payload")
    (run_dir / "excluded.txt").write_text("retain")
    transfer = {
        "identifiers": "stage_lab",
        "runtime_id": "server1_prod.user1",
        "system": "server1",
        "users": "user1",
        "source": str(source_root / "*"),
        "source_port": "",
        "destination": str(destination_root) + "/",
        "destination_port": "",
        "rsync_options": "--exclude=excluded.txt",
        "io_nice": "",
        "log_file": str(tmp_path / "stage_lab.log"),
        "flock_file": str(tmp_path / "stage_lab.lock"),
        "frequency": "",
    }

    result, managed_root = run_generated_transfer(tmp_path, transfer)
    spool_path = managed_root / "log" / "Landing_Zone_server1.transfers.tsv"
    with spool_path.open(newline="") as handle:
        rows = list(csv.DictReader(handle, delimiter="\t"))

    assert result.returncode == 0, result.stderr
    assert [row["status"] for row in rows] == [
        "started",
        "delivered",
        "completed",
    ]
    assert (destination_root / "RunExcluded" / "payload.txt").read_text() == "payload"
    assert not (destination_root / "RunExcluded" / "excluded.txt").exists()
    assert (run_dir / "excluded.txt").read_text() == "retain"


@pytest.mark.skipif(
    not (HAS_RSYNC and HAS_FLOCK and HAS_UUIDGEN),
    reason="requires rsync, flock, and uuidgen",
)
def test_pre_delivery_cleanup_preflight_failure_retries_transfer_not_cleanup(tmp_path):
    """A cleanup-phase preflight failure is not post-delivery recovery."""
    source_root = tmp_path / "source"
    destination_root = tmp_path / "destination"
    run_dir = source_root / "RunPreflight"
    nested_dir = run_dir / "nested"
    nested_dir.mkdir(parents=True)
    destination_root.mkdir()
    (nested_dir / "payload.txt").write_text("payload")
    transfer = {
        "identifiers": "stage_lab",
        "runtime_id": "server1_prod.user1",
        "system": "server1",
        "users": "user1",
        "source": str(source_root / "*"),
        "source_port": "",
        "destination": str(destination_root) + "/",
        "destination_port": "",
        "rsync_options": "",
        "io_nice": "",
        "log_file": str(tmp_path / "stage_lab.log"),
        "flock_file": str(tmp_path / "stage_lab.lock"),
        "frequency": "",
    }

    nested_dir.chmod(0o555)
    try:
        first, managed_root = run_generated_transfer(tmp_path, transfer)
        nested_dir.chmod(0o755)
        second, _ = run_generated_transfer(tmp_path, transfer)
    finally:
        if nested_dir.exists():
            nested_dir.chmod(0o755)

    spool_path = managed_root / "log" / "Landing_Zone_server1.transfers.tsv"
    with spool_path.open(newline="") as handle:
        rows = list(csv.DictReader(handle, delimiter="\t"))

    assert first.returncode == 0, first.stderr
    assert second.returncode == 0, second.stderr
    assert [row["status"] for row in rows] == [
        "started",
        "failed",
        "started",
        "delivered",
        "completed",
    ]
    assert rows[1]["phase"] == "cleanup"
    assert rows[2]["phase"] == "transfer"
    assert len({row["run_id"] for row in rows}) == 1
    assert len({row["attempt_id"] for row in rows}) == 2
    assert (
        destination_root / "RunPreflight" / "nested" / "payload.txt"
    ).read_text() == "payload"


@pytest.mark.skipif(
    not (HAS_FLOCK and HAS_UUIDGEN),
    reason="requires flock and uuidgen",
)
def test_transfer_failure_retains_reliable_phase_reason_and_exit_code(tmp_path):
    """A failed route execution should expose diagnostics without claiming delivery."""
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    fake_rsync = fake_bin / "rsync"
    fake_rsync.write_text(
        "#!/bin/sh\n"
        "if [ \"${1:-}\" = \"--dry-run\" ]; then exit 0; fi\n"
        "printf 'controlled rsync failure\\n' >&2\n"
        "exit 23\n"
    )
    fake_rsync.chmod(0o755)
    source_root = tmp_path / "source"
    destination_root = tmp_path / "destination"
    run_dir = source_root / "RunFailed"
    run_dir.mkdir(parents=True)
    destination_root.mkdir()
    (run_dir / "payload.txt").write_text("payload")
    transfer = {
        "identifiers": "stage_lab",
        "runtime_id": "server1_prod.user1",
        "system": "server1",
        "users": "user1",
        "source": str(source_root / "*"),
        "source_port": "",
        "destination": str(destination_root) + "/",
        "destination_port": "",
        "rsync_options": "",
        "io_nice": "",
        "log_file": str(tmp_path / "stage_lab.log"),
        "flock_file": str(tmp_path / "stage_lab.lock"),
        "frequency": "",
    }
    path = os.pathsep.join((str(fake_bin), os.environ.get("PATH", "")))

    result, managed_root = run_generated_transfer(
        tmp_path,
        transfer,
        env_overrides={"PATH": path},
    )
    spool_path = managed_root / "log" / "Landing_Zone_server1.transfers.tsv"
    with spool_path.open(newline="") as handle:
        rows = list(csv.DictReader(handle, delimiter="\t"))

    assert result.returncode == 0, result.stderr
    assert [row["status"] for row in rows] == ["started", "failed"]
    assert rows[-1]["phase"] == "transfer"
    assert rows[-1]["reason_code"] == "rsync_failed"
    assert rows[-1]["exit_code"] == "23"
    assert "controlled rsync failure" in rows[-1]["message"]
    assert not (destination_root / "RunFailed").exists()


def test_monitoring_api_queries_current_database_state_on_every_request(tmp_path):
    """A reload should observe database changes without regenerating an HTML file."""
    database_url = "sqlite:///{0}".format(tmp_path / "monitoring.sqlite")
    definition = TransferDefinition(
        identifier="stage_lab",
        runtime_id="server1_prod.user1",
        system="server1",
        user="user1",
        source="/source/*",
        destination="/destination/",
        tags=("lab",),
    )
    sync_transfer_definitions(database_url, [definition])
    application = MonitoringApplication(database_url)

    first_status, first_headers, first_body = application.respond(
        "/api/runs",
        "runtime_id=server1_prod.user1",
    )

    run_id = str(uuid.uuid4())
    attempt_id = str(uuid.uuid4())
    completed = create_transfer_event(
        transfer_identifier="stage_lab",
        system="server1",
        runtime_id="server1_prod.user1",
        execution_user="user1",
        status="completed",
        phase="cleanup",
        run_id=run_id,
        attempt_id=attempt_id,
        tags="lab",
    )
    spool_path = tmp_path / "events.tsv"
    spool_path.write_text(
        EVENT_HEADER + "\n" + event_to_tsv_row(completed) + "\n"
    )
    ingest_event_spool(database_url, str(spool_path))

    second_status, second_headers, second_body = application.respond(
        "/api/runs",
        "runtime_id=server1_prod.user1&tag=lab",
    )
    detail_status, _, detail_body = application.respond(
        "/api/runs/{0}".format(run_id),
        "",
    )
    html_status, _, html_body = application.respond("/", "")

    assert first_status == 200
    assert first_headers["Content-Type"] == "application/json; charset=utf-8"
    assert json.loads(first_body)["runs"][0]["state"] == (
        "configured but never observed"
    )
    assert second_status == 200
    assert second_headers["Content-Type"] == "application/json; charset=utf-8"
    assert json.loads(second_body)["runs"][0]["state"] == "completed"
    assert detail_status == 200
    assert json.loads(detail_body)["timeline"][0]["event_id"] == completed.event_id
    assert html_status == 200
    assert "<th>Last event</th>" in html_body
    assert "<th>Attempts</th>" in html_body
    assert '<meta http-equiv="refresh" content="60">' in html_body
    assert "Auto-refreshes every 60 seconds." in html_body
    assert "Last queried:" in html_body


def test_dashboard_admin_controls_notifications_and_issue_acknowledgements(tmp_path):
    database_url = f"sqlite:///{tmp_path / 'monitoring.sqlite'}"
    definition = TransferDefinition(identifier="route", runtime_id="runtime", system="host",
                                    user="operator", source="/source", destination="/destination")
    sync_transfer_definitions(database_url, [definition])
    token_file = tmp_path / "token"
    token_file.write_text("a" * 32)
    token_file.chmod(0o600)
    basic = 'Basic ' + b64encode(b'admin:' + b'a' * 32).decode()
    application = MonitoringApplication(database_url, tmp_path, ("runtime",), token_file)
    token = "Bearer " + "a" * 32

    def command(scope, target, action, authorization=token):
        return application.operate(authorization, json.dumps(dict(scope=scope, target=target, action=action)))[0]

    assert "<svg" in application.respond("/")[2]
    assert "operator-form" not in application.respond("/")[2]
    assert 'id="operator-form"' in application.respond("/admin", authorization=basic)[2]
    assert command("routes", "route", "drain", "") == 401
    assert command("routes", "another", "drain") == 400
    assert command("routes", "route", "drain") == 200
    assert application.operator.admission("route") == "drain"
    assert command("watches", "tag:review", "watch") == 200

    scheduled_time = (datetime.now(timezone.utc) + timedelta(seconds=1)).isoformat().replace("+00:00", "Z")
    complete = create_transfer_event("route", "host", "runtime", "operator", "completed", "cleanup",
                                     run_id=str(uuid.uuid4()), attempt_id=str(uuid.uuid4()), run_name="complete",
                                     event_time_utc=scheduled_time, tags="review")
    failed = create_transfer_event("route", "host", "runtime", "operator", "failed", "transfer",
                                   run_id=str(uuid.uuid4()), attempt_id=str(uuid.uuid4()), run_name="failure")
    spool = tmp_path / "events.tsv"
    spool.write_text(EVENT_HEADER + "\n" + "\n".join(map(event_to_tsv_row, [complete, failed])) + "\n")
    ingest_event_spool(database_url, spool)

    assert "Completion notifications" in application.respond("/")[2]
    assert scheduled_time in application.respond("/")[2]
    assert command("acknowledged", failed.event_id, "acknowledge") == 200
    report = application.respond("/")[2]
    assert "No failed runs or stale attempts in this view." in report
    assert "failure" in report
    assert failed.event_id in application.respond(f"/api/runs/{failed.run_id}")[2]


def test_admin_password_gates_the_page_and_actions(tmp_path):
    database = f"sqlite:///{tmp_path / 'password.sqlite'}"
    verifier = tmp_path / 'verifier'
    password = b'fixture password: separate from its vault unlock'
    salt = b'0' * 16
    derived = hashlib.pbkdf2_hmac('sha256', password, salt, 600_000)
    verifier.write_text(f'pbkdf2-sha256${600_000}${salt.hex()}${derived.hex()}\n')
    verifier.chmod(0o600)
    app = MonitoringApplication(database, tmp_path, ('test',), admin_password_file=verifier)
    authorization = 'Basic ' + b64encode(b'admin:' + password).decode()
    wrong = 'Basic ' + b64encode(b'admin:incorrect').decode()
    action = json.dumps({'scope': 'runtime', 'target': '', 'action': 'drain'})

    status, headers, page = app.respond('/admin')
    assert status == 401 and headers['WWW-Authenticate'].startswith('Basic ')
    assert 'operator-form' not in page
    assert app.respond('/')[0] == 200
    assert app.respond('/admin', authorization=wrong)[0] == 401
    assert app.respond('/admin', authorization='Basic !!!')[0] == 401
    assert app.respond('/admin', authorization=authorization, local_transport=False)[0] == 403
    status, _, page = app.respond('/admin', authorization=authorization)
    assert status == 200 and 'id="operator-form"' in page
    assert 'operator-token' not in page and password.decode() not in page
    assert app.operate('Bearer ' + password.decode(), action)[0] == 401
    assert app.operate(authorization, action, local_transport=False)[0] == 403
    assert app.operate(authorization, action)[0] == 200
    assert app.operator.admission('anything') == 'drain'
    verifier.chmod(0o644)
    assert app.respond('/admin', authorization=authorization)[0] == 404
    assert app.operate(authorization, action)[0] == 404


def test_shared_database_keeps_definitions_and_admin_scope_per_system(tmp_path):
    url = f"sqlite:///{tmp_path / 'shared.sqlite'}"
    route = TransferDefinition(identifier="shared-name", system="alpha", runtime_id="prod",
                               user="operator", source="/source-a", destination="/dest-a")
    sync_transfer_definitions(url, [route], scope_runtime_ids=["prod"], scope_system="alpha")
    other = replace(route, system="beta", flow_group="only-beta", source="/source-b", destination="/dest-b")
    sync_transfer_definitions(url, [other], scope_runtime_ids=["prod"], scope_system="beta")
    sync_transfer_definitions(url, [route], scope_runtime_ids=["prod"], scope_system="alpha")
    assert {(row["system"], row["source_path"]) for row in query_run_summaries(url)} == {
        ("alpha", "/source-a"), ("beta", "/source-b"),
    }
    token_file = tmp_path / "token"
    token_file.write_text("a" * 32)
    token_file.chmod(0o600)
    report = MonitoringApplication(url, tmp_path, ("prod",), token_file, "alpha")
    assert "source-b" in report.respond("/")[2]
    assert report.operate("Bearer " + "a" * 32, json.dumps(
        dict(scope="routes", action="drain", target="only-beta")))[0] == 400
    assert report.operate("Bearer " + "a" * 32, json.dumps(
        dict(scope="routes", action="drain", target="shared-name")))[0] == 200


def test_monitoring_report_hides_directoryless_errors_until_toggled(tmp_path):
    """The live report keeps route-only failures available without crowding the default view."""
    database_url = "sqlite:///{0}".format(tmp_path / "monitoring.sqlite")
    definition = TransferDefinition(
        identifier="stage_lab",
        runtime_id="server1_prod.user1",
        system="server1",
        user="user1",
        source="grid@grid:/source/*",
        destination="/destination/",
    )
    sync_transfer_definitions(database_url, [definition])
    failure = create_transfer_event(
        transfer_identifier="stage_lab",
        system="server1",
        runtime_id="server1_prod.user1",
        execution_user="user1",
        status="failed",
        phase="discovery",
        reason_code="ssh_timeout",
        exit_code=255,
        message="remote source discovery failed for grid@grid: connection timed out",
        source_path="grid@grid:/source/",
        destination_path="/destination/",
    )
    spool_path = tmp_path / "events.tsv"
    spool_path.write_text(EVENT_HEADER + "\n" + event_to_tsv_row(failure) + "\n")
    ingest_event_spool(database_url, str(spool_path))

    application = MonitoringApplication(database_url)
    hidden_status, _, hidden_html = application.respond("/", "")
    shown_status, _, shown_html = application.respond(
        "/",
        "runtime_id=server1_prod.user1&show_without_directory=1",
    )

    assert hidden_status == 200
    assert "remote source discovery failed" not in hidden_html
    assert "⚠️ 1 hidden error" in hidden_html
    assert "Show them" in hidden_html
    assert shown_status == 200
    assert "remote source discovery failed" in shown_html
    assert "ssh_timeout (exit 255)" in shown_html
    assert "Hide transfers without directories" in shown_html
    assert "Last queried:" in shown_html


def test_live_ingestor_rejects_an_unversioned_spool_without_guessing(tmp_path):
    """Schema-0 input should require an explicit cutover instead of live parsing."""
    spool_path = tmp_path / "legacy.tsv"
    spool_path.write_text(
        "event_time_utc\ttransfer_identifier\tsystem\tstatus\n"
        "2026-07-27T09:00:00Z\tstage_lab\tserver1\tcompleted\n"
    )
    database_url = "sqlite:///{0}".format(tmp_path / "monitoring.sqlite")

    with pytest.raises(
        UnsupportedEventSpool,
        match="live ingestion requires schema version 1",
    ):
        ingest_event_spool(database_url, str(spool_path))

    assert query_run_summaries(database_url) == []


@pytest.mark.skipif(
    not (HAS_FLOCK and HAS_UUIDGEN),
    reason="requires flock and uuidgen",
)
def test_route_discovery_failure_is_visible_without_run_or_attempt_identity(tmp_path):
    """Infrastructure failure before discovery should remain a route-level event."""
    source_root = tmp_path / "missing-source"
    destination_root = tmp_path / "destination"
    destination_root.mkdir()
    transfer = {
        "identifiers": "stage_lab",
        "runtime_id": "server1_prod.user1",
        "system": "server1",
        "users": "user1",
        "source": str(source_root / "*"),
        "source_port": "",
        "destination": str(destination_root) + "/",
        "destination_port": "",
        "rsync_options": "",
        "io_nice": "",
        "log_file": str(tmp_path / "stage_lab.log"),
        "flock_file": str(tmp_path / "stage_lab.lock"),
        "frequency": "",
    }

    result, managed_root = run_generated_transfer(tmp_path, transfer)
    repeated_result, _ = run_generated_transfer(tmp_path, transfer)
    spool_path = managed_root / "log" / "Landing_Zone_server1.transfers.tsv"
    database_url = "sqlite:///{0}".format(tmp_path / "monitoring.sqlite")
    ingest_event_spool(database_url, str(spool_path))
    summary = query_run_summaries(database_url)[0]

    assert result.returncode == 0, result.stderr
    assert repeated_result.returncode == 0, repeated_result.stderr
    assert len(spool_path.read_text().splitlines()) == 2
    assert summary["run_id"] is None
    assert summary["attempt_count"] is None
    assert summary["state"] == "failed before delivery"
    assert summary["latest_failure_phase"] == "discovery"
    assert summary["reason_code"] == "source_missing"


@pytest.mark.skipif(
    not (HAS_FLOCK and HAS_UUIDGEN),
    reason="requires flock and uuidgen",
)
def test_remote_discovery_failure_keeps_ssh_reason_and_diagnostic(tmp_path):
    """An SSH outage must not be recorded as a missing remote directory."""
    fake_bin = tmp_path / "bin"
    fake_bin.mkdir()
    fake_ssh = fake_bin / "ssh"
    fake_ssh.write_text(
        "#!/bin/sh\n"
        "printf 'ssh: connect to host remote port 22: Connection timed out\\n' >&2\n"
        "exit 255\n"
    )
    fake_ssh.chmod(0o755)
    fake_od = fake_bin / "od"
    fake_od.write_text("#!/bin/sh\nprintf '0\\n'\n")
    fake_od.chmod(0o755)
    transfer = {
        "identifiers": "stage_remote",
        "runtime_id": "server1_prod.user1",
        "system": "server1",
        "users": "user1",
        "source": "user@remote:/source/*",
        "source_port": "",
        "destination": str(tmp_path / "destination") + "/",
        "destination_port": "",
        "rsync_options": "",
        "io_nice": "",
        "log_file": str(tmp_path / "stage_remote.log"),
        "flock_file": str(tmp_path / "stage_remote.lock"),
    }
    path = os.pathsep.join((str(fake_bin), os.environ.get("PATH", "")))

    result, managed_root = run_generated_transfer(
        tmp_path,
        transfer,
        env_overrides={"PATH": path},
    )
    spool_path = managed_root / "log" / "Landing_Zone_server1.transfers.tsv"
    with spool_path.open(newline="") as handle:
        rows = list(csv.DictReader(handle, delimiter="\t"))

    assert result.returncode == 0, result.stderr
    assert len(rows) == 1
    assert rows[0]["phase"] == "discovery"
    assert rows[0]["reason_code"] == "ssh_timeout"
    assert rows[0]["exit_code"] == "255"
    assert "Connection timed out" in rows[0]["message"]


@pytest.mark.skipif(
    not (HAS_FLOCK and HAS_UUIDGEN),
    reason="requires flock and uuidgen",
)
def test_repeated_metadata_failure_is_suppressed(tmp_path):
    """An unchanged metadata discovery failure should remain one route fact."""
    source_root = tmp_path / "source"
    destination_root = tmp_path / "destination"
    run_dir = source_root / "RunInvalid"
    metadata_dir = run_dir / ".landing_zones"
    metadata_dir.mkdir(parents=True)
    destination_root.mkdir()
    (metadata_dir / "landingzone-run-metadata.tsv").write_text(
        "schema_version\t1\nrun_name\tRunInvalid\n"
    )
    transfer = {
        "identifiers": "stage_lab",
        "runtime_id": "server1_prod.user1",
        "system": "server1",
        "users": "user1",
        "source": str(source_root / "*"),
        "source_port": "",
        "destination": str(destination_root) + "/",
        "destination_port": "",
        "rsync_options": "",
        "io_nice": "",
        "log_file": str(tmp_path / "stage_lab.log"),
        "flock_file": str(tmp_path / "stage_lab.lock"),
        "frequency": "",
    }

    first, managed_root = run_generated_transfer(tmp_path, transfer)
    second, _ = run_generated_transfer(tmp_path, transfer)
    second_metadata_dir = source_root / "RunAlsoInvalid" / ".landing_zones"
    second_metadata_dir.mkdir(parents=True)
    (second_metadata_dir / "landingzone-run-metadata.tsv").write_text(
        "schema_version\t1\nrun_name\tRunAlsoInvalid\n"
    )
    third, _ = run_generated_transfer(tmp_path, transfer)
    spool_path = managed_root / "log" / "Landing_Zone_server1.transfers.tsv"
    with spool_path.open(newline="") as handle:
        rows = list(csv.DictReader(handle, delimiter="\t"))

    assert first.returncode == 0, first.stderr
    assert second.returncode == 0, second.stderr
    assert third.returncode == 0, third.stderr
    assert len(rows) == 2
    assert {row["directory"] for row in rows} == {
        "RunInvalid",
        "RunAlsoInvalid",
    }
    assert {row["reason_code"] for row in rows} == {"metadata_invalid"}
    assert {row["run_id"] for row in rows} == {""}
    assert {row["attempt_id"] for row in rows} == {""}


@pytest.mark.skipif(
    not (HAS_FLOCK and HAS_UUIDGEN),
    reason="requires flock and uuidgen",
)
def test_repeated_readiness_observer_failure_is_suppressed(tmp_path):
    """An unchanged readiness diagnostic should not grow event history."""
    fake_python = tmp_path / "failing-python"
    fake_python.write_text(
        "#!/bin/sh\nprintf 'controlled readiness failure\\n' >&2\nexit 7\n"
    )
    fake_python.chmod(0o755)
    source_root = tmp_path / "source"
    destination_root = tmp_path / "destination"
    run_dir = source_root / "RunReadinessFailure"
    run_dir.mkdir(parents=True)
    destination_root.mkdir()
    (run_dir / "payload.txt").write_text("payload")
    transfer = {
        "identifiers": "stage_lab",
        "runtime_id": "server1_prod.user1",
        "system": "server1",
        "users": "user1",
        "source": str(source_root / "*"),
        "source_port": "",
        "destination": str(destination_root) + "/",
        "destination_port": "",
        "rsync_options": "",
        "io_nice": "",
        "log_file": str(tmp_path / "stage_lab.log"),
        "flock_file": str(tmp_path / "stage_lab.lock"),
        "frequency": "",
        "is_entry_point": "TRUE",
        "readiness_policy": "stable_snapshot",
    }

    first, managed_root = run_generated_transfer(
        tmp_path,
        transfer,
        env_overrides={"LANDINGZONES_PYTHON": str(fake_python)},
    )
    second, _ = run_generated_transfer(
        tmp_path,
        transfer,
        env_overrides={"LANDINGZONES_PYTHON": str(fake_python)},
    )
    spool_path = managed_root / "log" / "Landing_Zone_server1.transfers.tsv"
    with spool_path.open(newline="") as handle:
        rows = list(csv.DictReader(handle, delimiter="\t"))

    assert first.returncode == 0, first.stderr
    assert second.returncode == 0, second.stderr
    assert len(rows) == 1
    assert rows[0]["status"] == "failed"
    assert rows[0]["phase"] == "readiness"
    assert "controlled readiness failure" in rows[0]["message"]
    assert rows[0]["attempt_id"] == ""


@pytest.mark.skipif(
    not (HAS_RSYNC and HAS_FLOCK and HAS_UUIDGEN),
    reason="requires rsync, flock, and uuidgen",
)
def test_event_spool_write_failure_is_diagnostic_not_a_transfer_failure(tmp_path):
    """Best-effort observability should never roll back valid data movement."""
    source_root = tmp_path / "source"
    destination_root = tmp_path / "destination"
    run_dir = source_root / "RunObservable"
    run_dir.mkdir(parents=True)
    destination_root.mkdir()
    (run_dir / "payload.txt").write_text("payload")
    blocked_spool_path = tmp_path / "spool-is-a-directory"
    blocked_spool_path.mkdir()
    transfer = {
        "identifiers": "stage_lab",
        "runtime_id": "server1_prod.user1",
        "system": "server1",
        "users": "user1",
        "source": str(source_root / "*"),
        "source_port": "",
        "destination": str(destination_root) + "/",
        "destination_port": "",
        "rsync_options": "",
        "io_nice": "",
        "log_file": str(tmp_path / "stage_lab.log"),
        "flock_file": str(tmp_path / "stage_lab.lock"),
        "frequency": "",
    }

    result, _ = run_generated_transfer(
        tmp_path,
        transfer,
        config_overrides={
            "report_transfer_log_file": str(blocked_spool_path),
        },
    )

    assert result.returncode == 0, result.stderr
    assert not run_dir.exists()
    assert (destination_root / "RunObservable" / "payload.txt").read_text() == (
        "payload"
    )
    assert "event spool append failed" in (
        tmp_path / "stage_lab.log.mini"
    ).read_text()


def test_service_ingestion_picks_up_appended_events_and_late_sources(tmp_path, monkeypatch):
    from landingzones import monitoring_service

    clock = [0.0]
    monkeypatch.setattr(monitoring_service.time, 'monotonic', lambda: clock[0])
    database_url = 'sqlite:///' + str(tmp_path / 'monitor.sqlite')
    spool = tmp_path / 'events.tsv'
    ingestor = monitoring_service.SpoolIngestion(database_url, [str(spool)], 10)
    ingestor.poll(startup=True)  # A writer may not have created its spool yet.
    run_id = str(uuid.uuid4())
    event = create_transfer_event(
        transfer_identifier='route', system='server1', runtime_id='server1_prod.user1',
        execution_user='user1', status='started', phase='transfer',
        run_id=run_id, attempt_id=str(uuid.uuid4()),
    )
    spool.write_text(EVENT_HEADER + '\n' + event_to_tsv_row(event) + '\n')
    clock[0] = 10.0
    ingestor.poll()
    application = MonitoringApplication(database_url)
    status, _, body = application.respond('/api/runs/' + run_id, '')
    assert status == 200
    assert len(json.loads(body)['timeline']) == 1
    from dataclasses import replace
    event = replace(event, event_id=str(uuid.uuid4()), status='delivered', phase='promotion')
    with spool.open('a') as handle:
        handle.write(event_to_tsv_row(event) + '\n')
    ingestor.poll()  # Not due yet.
    assert len(query_run_detail(database_url, run_id)['timeline']) == 1
    clock[0] = 20.0
    ingestor.poll()
    status, _, body = application.respond('/api/runs/' + run_id, '')
    assert status == 200
    assert [row['status'] for row in json.loads(body)['timeline']] == ['started', 'delivered']
    clock[0] = 30.0
    ingestor.poll()
    assert len(query_run_detail(database_url, run_id)['timeline']) == 2


def test_service_ingestion_rejects_legacy_source_and_retries_runtime_failure(tmp_path, monkeypatch, caplog):
    from landingzones import monitoring_service

    clock = [0.0]
    monkeypatch.setattr(monitoring_service.time, 'monotonic', lambda: clock[0])
    spool = tmp_path / 'legacy.tsv'
    spool.write_text('event_time_utc\ttransfer_identifier\n')
    ingestor = monitoring_service.SpoolIngestion(
        'sqlite:///' + str(tmp_path / 'monitor.sqlite'), [str(spool)], 10
    )
    with pytest.raises(UnsupportedEventSpool):
        ingestor.poll(startup=True)
    spool.write_text(EVENT_HEADER + '\n')
    ingestor.poll(startup=True)
    spool.write_text('event_time_utc\ttransfer_identifier\n')
    clock[0] = 10.0
    ingestor.poll()
    assert 'Monitoring ingestion failed' in caplog.text
    spool.write_text(EVENT_HEADER + '\n')
    clock[0] = 20.0
    ingestor.poll()


def test_http_service_polls_without_browser_requests_and_closes_socket(tmp_path, monkeypatch):
    from landingzones import monitoring_service

    clock = [0.0]
    monkeypatch.setattr(monitoring_service.time, 'monotonic', lambda: clock[0])
    spool = tmp_path / 'events.tsv'
    spool.write_text(EVENT_HEADER + '\n')
    database_url = 'sqlite:///' + str(tmp_path / 'monitor.sqlite')
    run_id = str(uuid.uuid4())
    event = create_transfer_event(
        transfer_identifier='route', system='server1', runtime_id='server1_prod.user1',
        execution_user='user1', status='started', phase='transfer',
        run_id=run_id, attempt_id=str(uuid.uuid4()),
    )
    closed = []

    class LocalServer:
        def __init__(self, address, handler):
            assert address == ('127.0.0.1', 8080)

        def serve_forever(self):
            with spool.open('a') as handle:
                handle.write(event_to_tsv_row(event) + '\n')
            clock[0] = 10.0
            self.service_actions()
            assert len(query_run_detail(database_url, run_id)['timeline']) == 1

        def server_close(self):
            closed.append(True)

    monkeypatch.setattr(monitoring_service, 'ThreadingHTTPServer', LocalServer)
    monitoring_service.serve_monitoring(database_url, spools=[str(spool)], ingest_interval=10)
    assert closed == [True]


def test_monitoring_tracks_concurrent_attempts_heartbeats_and_history(tmp_path):
    database = "sqlite:///{}".format(tmp_path / "report.sqlite")
    spool = tmp_path / "events.tsv"
    run = str(uuid.uuid4())
    other_run = str(uuid.uuid4())
    first, retry, publish, side = (str(uuid.uuid4()) for _ in range(4))
    base = datetime.now(timezone.utc).replace(microsecond=0)
    rows = []

    def add(offset, attempt, *, phase="transfer", status="started", route="incoming",
            run_id=run, request="req-a", **fields):
        stamp = (base + timedelta(seconds=offset)).isoformat().replace("+00:00", "Z")
        rows.append(create_transfer_event(route, "server1", "lab", "operator", status, phase,
            event_time_utc=stamp, run_id=run_id, attempt_id=attempt, run_name="panel_A",
            message=json.dumps(dict(request_id=request, **fields))))

    def progress(done=None, rate=None, eta=None):
        return dict(bytes_done=done, bytes_total=500000, files_total=40,
                    rate_bytes_per_second=rate, eta_seconds=eta)

    def ingest():
        spool.write_text(EVENT_HEADER + "\n" + "".join(event_to_tsv_row(e) + "\n" for e in rows))
        ingest_event_spool(database, str(spool))

    add(-200, first, progress=progress())
    add(-180, first, progress=progress(230000, 9999, 60))
    add(-168, first, status="failed")
    add(-160, retry, progress=progress())
    add(-159, retry, progress=progress(120000, 8888, 70))
    add(-3, retry, heartbeat=True)
    add(-2, side, route="outgoing", request="req-b", progress=progress())
    add(-1, side, route="outgoing", request="req-b", progress=progress(250000, 10000, 25))
    add(-10, str(uuid.uuid4()), run_id=other_run, request="req-c")   # Older producer.
    ingest()

    app = MonitoringApplication(database)
    summary = json.loads(app.respond("/api/runs")[2])["runs"]
    assert len(summary) == 2
    current = next(r for r in summary if r["run_id"] == run)
    assert current["attempt_count"] == 3
    attempts = {a["attempt_id"]: a for a in current["activity"]}
    assert set(attempts) == {retry, side}
    stale = attempts[retry]
    assert stale["started_at_utc"] == rows[3].event_time_utc
    assert stale["elapsed_seconds"] >= 160
    assert stale["observation"] == "recent" and stale["measurement"] == "stale"
    assert stale["last_heartbeat_at_utc"] == rows[5].event_time_utc
    assert stale["progress"] == progress(120000)
    assert attempts[side]["progress"] == progress(250000, 10000, 25)
    scoped = json.loads(app.respond("/api/runs", "transfer_identifier=incoming")[2])["runs"]
    assert {a["transfer_identifier"] for r in scoped for a in r["activity"]} == {"incoming"}
    assert {r["run_id"] for r in scoped} == {run, other_run}
    legacy = next(r for r in summary if r["run_id"] == other_run)["activity"][0]
    assert legacy["measurement"] == "unmeasured" and legacy["observation"] == "last reported"
    html = app.respond("/")[2]
    assert "panel_A" in html and "incoming" in html and "outgoing" in html
    assert "10 kB/s" in html and "8.9 kB/s" not in html
    assert '<span>Successes · last 48 hours</span><strong>0</strong>' in html
    assert '<span>Active transfers</span><strong>2</strong>' in html

    # Ingest a whole-second event after a later microsecond event in the same second.
    add(-0.7, publish, phase="promotion", heartbeat=True)
    add(-1, retry, progress=progress(500000))
    ingest()
    detail = json.loads(app.respond("/api/runs/" + run)[2])
    assert detail["timeline"][-1]["attempt_id"] == publish
    assert len(detail["timeline"]) == 10
    phases = {a["attempt_id"]: a for a in detail["attempts"]}
    assert phases[first]["progress"] == progress(230000)
    assert phases[first]["status"] == "failed"
    assert phases[retry]["measurement"] == "historical" and phases[retry]["elapsed_seconds"] == 159
    assert phases[publish]["previous_payload"]["progress"] == progress(500000)
    assert phases[publish]["progress"] is None
    assert phases[side]["is_current"]
    assert "9999" not in app.respond("/runs/" + run)[2]


def test_run_details_show_full_paths_for_each_observed_route(tmp_path):
    database = f"sqlite:///{tmp_path / 'report.sqlite'}"
    spool = tmp_path / 'events.tsv'
    run_id = str(uuid.uuid4())
    run_name = 'run_42'
    publish_attempt = str(uuid.uuid4())
    events = [
        create_transfer_event(
            'receive', 'receiver', 'runtime', 'operator', 'completed', 'cleanup',
            run_id=run_id, attempt_id=str(uuid.uuid4()), run_name=run_name, directory=run_name,
            source_path=f'sequencer:/runs & checks/{run_name}', destination_path=f'/incoming/{run_name}',
            event_time_utc='2026-01-05T12:00:00Z',
        ),
        *[
            create_transfer_event(
                'publish', 'receiver', 'runtime', 'operator', status, 'transfer',
                run_id=run_id, attempt_id=publish_attempt, run_name=run_name,
                source_path='/incoming/', destination_path='sftp://operator@archive:2222/projects/',
                event_time_utc=stamp, message=message,
            )
            for status, stamp, message in [
                ('started', '2026-01-05T12:00:01Z', ''),
                ('failed', '2026-01-05T12:00:02Z', 'Permission denied <archive>'),
            ]
        ],
    ]
    spool.write_text(EVENT_HEADER + '\n' + '\n'.join(map(event_to_tsv_row, events)) + '\n')
    ingest_event_spool(database, str(spool))

    hosts = [dict(label='Sequencer', kind='sequencer', aliases=['sequencer']),
             dict(label='Calc', kind='server', aliases=['receiver']),
             dict(label='uGerm', kind='server', aliases=['archive'])]
    status, _, html = MonitoringApplication(database, map_hosts=hosts).respond(f'/runs/{run_id}')
    assert status == 200
    journey = html.split('<div class="detail-journey">', 1)[1].split('</section>', 1)[0]
    assert journey.index('<strong>Sequencer</strong>') < journey.index('<strong>Calc</strong>')
    assert journey.index('<strong>Calc</strong>') < journey.index('<strong>uGerm</strong>')
    assert journey.count('<li class="detail-node">') == 3
    assert 'class="detail-hop completed" href="#transfer-hop-1"' in journey
    assert 'class="detail-hop failed" href="#transfer-hop-2" aria-current="step"' in journey
    paths = html.split('<table class="transfer-paths">', 1)[1].split('</table>', 1)[0]
    assert '<th>From path</th><th>To path</th><th>Last status</th>' in paths
    received, published, end = paths.split('<tbody>', 1)[1].split('</tr>')
    assert end == '</tbody>'
    assert 'id="transfer-hop-1"' in received and 'id="transfer-hop-2"' in published
    assert f'<code>sequencer:/runs &amp; checks/{run_name}</code>' in received
    assert f'<code>/incoming/{run_name}</code>' in received
    assert 'class="progress-complete">Completed</strong>' in received
    assert f'<code>/incoming/{run_name}</code>' in published
    assert f'<code>/projects/{run_name}</code><small>operator@archive:2222</small>' in published
    assert 'class="progress-failed">Failed</strong><small>Transfer</small>' in published
    assert '<small>Permission denied &lt;archive&gt;</small>' in published
    assert 'sftp://' not in paths
    assert f'{run_name}/{run_name}' not in paths


@pytest.mark.parametrize(('age', 'state', 'label'), [
    (10, 'active', 'In progress'),
    (600, 'stale', 'Stale observation'),
])
def test_run_journey_distinguishes_active_and_stale_hops(tmp_path, age, state, label):
    database = f"sqlite:///{tmp_path / 'report.sqlite'}"
    spool = tmp_path / 'events.tsv'
    run_id = str(uuid.uuid4())
    stamp = (datetime.now(timezone.utc) - timedelta(seconds=age)).isoformat().replace('+00:00', 'Z')
    event = create_transfer_event(
        'publish', 'receiver', 'runtime', 'operator', 'started', 'transfer', event_time_utc=stamp,
        run_id=run_id, attempt_id=str(uuid.uuid4()), run_name='run_42',
        source_path='/incoming', destination_path='ssh://operator@archive/projects',
    )
    spool.write_text(EVENT_HEADER + '\n' + event_to_tsv_row(event) + '\n')
    ingest_event_spool(database, str(spool))

    status, _, html = MonitoringApplication(database).respond(f'/runs/{run_id}')
    assert status == 200
    journey = html.split('<div class="detail-journey">', 1)[1].split('</section>', 1)[0]
    assert f'class="detail-hop {state}" href="#transfer-hop-1" aria-current="step"' in journey
    assert f'<strong>{label}</strong>' in journey


@pytest.mark.parametrize('outcome', ['paused', 'cancelled'])
def test_report_shows_acknowledged_operator_stop(tmp_path, outcome):
    database = f"sqlite:///{tmp_path / 'report.sqlite'}"
    spool = tmp_path / 'events.tsv'
    run_id, attempt_id = (str(uuid.uuid4()) for _ in range(2))
    base = datetime.now(timezone.utc) - timedelta(seconds=10)

    def event(offset, status, detail='', *, attempt=attempt_id):
        stamp = (base + timedelta(seconds=offset)).isoformat().replace('+00:00', 'Z')
        return create_transfer_event(
            'copy', 'sender', 'runtime', 'operator', status, 'transfer',
            event_time_utc=stamp,
            run_id=run_id, attempt_id=attempt, run_name='example_run',
            source_path='/outgoing', destination_path='ssh://operator@receiver/incoming',
            message=json.dumps({'request_id': 'example-request', 'detail': detail}),
        )

    events = [event(0, 'started'), event(2, 'waiting', f'Operator {outcome}')]
    spool.write_text(EVENT_HEADER + '\n' + '\n'.join(map(event_to_tsv_row, events)) + '\n')
    ingest_event_spool(database, str(spool))

    app = MonitoringApplication(database)
    summary, = query_run_summaries(database)
    assert summary['state'] == summary['current_status'] == outcome
    assert summary['current_phase'] is None and summary['last_event_phase'] == 'transfer'
    activity, = summary['activity']
    assert activity['status'] == outcome and activity['observation'] == 'ended'
    assert activity['elapsed_seconds'] == 2
    _, _, overview = app.respond('/')
    assert '<span>Active transfers</span><strong>0</strong>' in overview
    assert f'>{outcome.capitalize()}</strong>' in overview
    _, _, detail = app.respond(f'/runs/{run_id}')
    assert f'class="detail-hop {outcome}"' in detail
    assert f'>{outcome.capitalize()}</strong><small>Transfer</small>' in detail

    if outcome == 'paused':
        with spool.open('a') as handle:
            handle.write(event_to_tsv_row(event(4, 'started', attempt=str(uuid.uuid4()))) + '\n')
        ingest_event_spool(database, str(spool))
        summary, = query_run_summaries(database)
        assert summary['state'] == 'in progress' and summary['current_phase'] == 'transfer'
        history = query_run_detail(database, run_id)['attempts']
        assert [attempt['status'] for attempt in history] == ['paused', 'started']


def test_monitoring_does_not_borrow_measurements_from_prior_attempt_or_request(tmp_path):
    database = "sqlite:///{}".format(tmp_path / "report.sqlite")
    run = str(uuid.uuid4())
    base = datetime(2026, 1, 5, 12, tzinfo=timezone.utc)
    rows = []
    for offset, request, sample in ((0, "a", {"bytes_done":40, "bytes_total":50}),
                                     (10, "a", {"bytes_total":50}),
                                     (20, "b", {"bytes_done":100, "bytes_total":1})):
        event = create_transfer_event("move", "host", "prod", "worker", "started", "transfer",
            event_time_utc=(base + timedelta(seconds=offset)).isoformat().replace("+00:00", "Z"),
            run_id=run, attempt_id=str(uuid.uuid4()),
            message=json.dumps(dict(request_id=request, progress=sample)))
        rows.append(event)
    spool = tmp_path / "events.tsv"
    spool.write_text(EVENT_HEADER + "\n" + "".join(event_to_tsv_row(e) + "\n" for e in rows))
    ingest_event_spool(database, str(spool))
    attempts = query_run_summaries(database, now=base + timedelta(minutes=3))[0]["activity"]
    assert len(attempts) == 2
    reset, malformed = attempts
    assert reset["attempt_id"] == rows[1].attempt_id
    assert reset["progress"]["bytes_done"] is None and reset["measurement"] == "unmeasured"
    assert malformed["progress"] is None and malformed["observation"] == "stale"


def test_scheduler_snapshot_drives_index_and_api_without_transfer_events(tmp_path):
    state = tmp_path / 'state'
    folder = state / 'scheduler'
    folder.mkdir(parents=True)
    snapshot = folder / 'status.json'
    app = MonitoringApplication('sqlite:///' + str(tmp_path/'report.sqlite'), state, ['runtime-A'])
    assert json.loads(app.respond('/api/scheduler')[2])['scheduler'] is None
    assert 'id="discovery"' not in app.respond('/')[2]
    assert 'scheduler' not in json.loads(app.respond('/api/runs')[2])

    now = datetime.now(timezone.utc)
    stamp = now.isoformat()
    old = (now - timedelta(hours=1)).isoformat()
    future = (now + timedelta(seconds=120)).isoformat()

    def route(name, status, reason=None, **changes):
        row = dict(transfer_identifier=name, state=status, wait_reason=reason, worker_pid=None,
                   last_scanned_at_utc=old, next_due_at_utc=future, started_at_utc=None)
        return dict(row, **changes)

    report = dict(schema_version=1, runtime_id='runtime-A', observed_at_utc=stamp, enabled=True,
                  dispatcher_pid=21, max_concurrent_transfers=1, discovery_interval_seconds=120,
                  routes=[route('pull', 'running', started_at_utc=stamp, worker_pid=22),
                          route('held-by-queue', 'due', 'overlapping_queue'),
                          route('ready<&', 'due', 'slots'), route('empty', 'scheduled'),
                          route('needs retry', 'deferred', 'external_contention'),
                          route('broken', 'failed'), route('pending', 'due')])
    snapshot.write_text(json.dumps(report))
    current = json.loads(app.respond('/api/scheduler')[2])['scheduler']
    assert current == json.loads(app.respond('/api/runs')[2])['scheduler']
    assert current['observation'] == 'recent' and current['running_routes'] == 1
    assert current['routes'][0]['worker_pid'] == 22 and current['routes'][3]['last_scanned_at_utc'] == old
    assert current['routes'][3]['next_due_at_utc'] == future
    html = app.respond('/')[2]
    assert 'href="#discovery"' in html and 'Waiting for a shared queue' in html
    assert 'Waiting for a slot' in html and 'ready&lt;&amp;' in html and 'ready<&' not in html
    assert 'Queued for discovery' in html and 'Deferred by another lock holder' in html
    selected = json.loads(app.respond('/api/scheduler', 'transfer_identifier=empty')[2])['scheduler']
    assert [r['transfer_identifier'] for r in selected['routes']] == ['empty']
    assert json.loads(app.respond('/api/scheduler', 'runtime_id=unrelated')[2])['scheduler'] is None
    assert 'held-by-queue' not in app.respond('/', 'q=empty')[2]
    assert 'runtime-A' in app.respond('/', 'q=empty')[2]

    report['observed_at_utc'] = old
    snapshot.write_text(json.dumps(report))
    assert 'Stale scheduler observation' in app.respond('/')[2]
    report.update(enabled=False, dispatcher_pid=None, routes=[route('empty', 'held')])
    snapshot.write_text(json.dumps(report))
    assert json.loads(app.respond('/api/scheduler')[2])['scheduler']['observation'] == 'held'
    report.update(runtime_id='unselected')
    snapshot.write_text(json.dumps(report))
    assert json.loads(app.respond('/api/scheduler')[2])['scheduler'] is None


def test_bad_scheduler_sidecar_keeps_existing_package_report_available(tmp_path):
    state = tmp_path / 'state'
    folder = state / 'scheduler'
    folder.mkdir(parents=True)
    snapshot = folder / 'status.json'
    app = MonitoringApplication('sqlite:///' + str(tmp_path/'report.sqlite'), state)
    for value in ('invalid', '{"schema_version":77}', '{"schema_version":1,"runtime_id":"A","routes":[]}'):
        snapshot.write_text(value)
        status, _, text = app.respond('/api/scheduler')
        assert status == 200 and json.loads(text)['scheduler']['observation'] == 'unavailable'
        assert 'Run history' in app.respond('/')[2]
    snapshot.unlink()
    secret = tmp_path / 'other-file'
    secret.write_text('Unrelated private text')
    snapshot.symlink_to(secret)
    assert 'Unrelated private text' not in app.respond('/')[2]
    assert json.loads(app.respond('/api/scheduler')[2])['scheduler']['observation'] == 'unavailable'
    snapshot.unlink()
    os.mkfifo(snapshot)
    assert json.loads(app.respond('/api/scheduler')[2])['scheduler']['observation'] == 'unavailable'


def test_completed_handoff_stays_out_of_active_attempts_until_downstream_observed(tmp_path):
    database = 'sqlite:///' + str(tmp_path/'report.sqlite')
    app = MonitoringApplication(database, scheduler_runtime_ids=['lab'])
    definitions = [
        TransferDefinition(identifier='collect', runtime_id='lab', system='host', user='worker',
                           source='/incoming', destination='/handoff/', flow_group='collect'),
        TransferDefinition(identifier='archive', runtime_id='lab', system='host', user='worker',
                           source='/handoff', destination='/archive/', flow_group='archive', is_end_point=True),
    ]
    sync_transfer_definitions(database, definitions)
    run, upstream, downstream = (str(uuid.uuid4()) for _ in range(3))
    spool = tmp_path/'events.tsv'
    spool.write_text(EVENT_HEADER + '\n')
    now = datetime.now(timezone.utc).replace(microsecond=0)

    def record(route, attempt, status, phase, offset):
        event = create_transfer_event(route, 'host', 'lab', 'worker', status, phase,
            event_time_utc=(now + timedelta(seconds=offset)).isoformat().replace('+00:00', 'Z'),
            run_id=run, attempt_id=attempt, run_name='panel_A')
        with spool.open('a') as stream:
            stream.write(event_to_tsv_row(event) + '\n')
        ingest_event_spool(database, str(spool))

    def summary():
        return next(row for row in json.loads(app.respond('/api/runs')[2])['runs'] if row['run_id'] == run)

    record('collect', upstream, 'started', 'transfer', -65)
    record('collect', upstream, 'completed', 'cleanup', -30)
    # An otherwise matching disabled consumer does not create a pending handoff.
    from dataclasses import replace
    sync_transfer_definitions(database, [definitions[0], replace(definitions[1], enabled=False),
                                        replace(definitions[1], identifier='foreign', system='other')])
    assert summary()['state'] == 'completed'
    sync_transfer_definitions(database, definitions)
    waiting = summary()
    assert waiting['state'] == 'awaiting downstream observation'
    assert waiting['current_phase'] is None and waiting['last_event_phase'] == 'cleanup'
    assert waiting['run_age_seconds'] >= 65
    assert all(a['ended_at_utc'] for a in waiting['activity'])
    html = app.respond('/')[2]
    current = html.split('<section id="current">', 1)[1].split('</section>', 1)[0]
    history = html.split('<section id="history">', 1)[1]
    assert 'panel_A' not in current and 'No current attempts reported' in current
    assert '<th>Run age</th>' in history and 'route complete · awaiting downstream observation' in history
    assert 'in progress (cleanup)' not in history

    # Late ingestion of a downstream observation just before upstream cleanup.
    record('archive', downstream, 'started', 'transfer', -31)
    active = summary()
    assert active['transfer_identifier'] == 'collect'
    assert active['state'] == 'route completed' and active['current_phase'] is None
    assert active['last_event_phase'] == 'cleanup'
    live = [a for a in active['activity'] if a['ended_at_utc'] is None]
    assert [(a['transfer_identifier'], a['phase']) for a in live] == [('archive', 'transfer')]
    record('archive', downstream, 'started', 'transfer', -20)
    assert summary()['state'] == 'in progress' and summary()['current_phase'] == 'transfer'
    assert 'panel_A' in app.respond('/')[2].split('<section id="attention">')[0]
    record('archive', downstream, 'completed', 'cleanup', -10)
    assert summary()['state'] == 'completed' and summary()['run_age_seconds'] is None
    assert 'No current attempts reported' in app.respond('/')[2]


def test_route_map_uses_shared_nodes_and_links_filtered_journeys_to_routes(tmp_path):
    url = f"sqlite:///{tmp_path / 'map.sqlite'}"
    pull = TransferDefinition(identifier="pull", system="controller", runtime_id="prod", user="operator",
                              source="sftp://instrument@127.0.0.1:22240/ready", destination="/handoff")
    push = replace(pull, identifier="push", source="/handoff",
                   destination="sftp://operator@127.0.0.1:22247/outgoing")
    finish = replace(pull, identifier="finish", system="compute", source="/outgoing", destination="/delivered",
                     is_end_point=True)
    inbound = replace(push, identifier="return", source="operator@ssicompute:/incoming",
                      destination="/returned")
    parallel = replace(push, identifier="parallel", source="/parallel")
    remote = replace(pull, identifier="remote", system="analysis", source="/outgoing", destination="/archive")
    disabled = replace(finish, identifier="disabled", enabled=False,
                       destination="sftp://operator@retired.example/archive")
    sync_transfer_definitions(url, [pull, push, inbound, parallel, remote, finish, disabled])
    token = tmp_path / "token"
    token.write_text("a" * 32)
    token.chmod(0o600)
    basic = 'Basic ' + b64encode(b'admin:' + b'a' * 32).decode()
    app = MonitoringApplication(url, tmp_path, ("prod",), token, "controller", map_hosts=[
        dict(label="Sequencers", kind="sequencer", aliases=["127.0.0.1:22240"]),
        dict(label="Calc", kind="server", aliases=["controller"]),
        dict(label="uGerm", kind="server", aliases=["analysis"]),
        dict(label="SSI Compute", kind="server", aliases=["127.0.0.1:22247", "compute", "ssicompute"]),
    ], route_groups={'Sequencers': ['pull'], 'KMA routes': ['return']})
    current = datetime.now(timezone.utc).replace(microsecond=0)
    flight_id = str(uuid.uuid4())
    completed_id = str(uuid.uuid4())
    failed_id = str(uuid.uuid4())
    retired_id = str(uuid.uuid4())

    def event(route, run_id, name, status, phase, age, tag, extra=None):
        return create_transfer_event(
            route.identifier, route.system, route.runtime_id, "operator", status, phase,
            event_time_utc=(current - age).isoformat().replace("+00:00", "Z"),
            run_id=run_id, run_name=name, attempt_id=str(uuid.uuid4()),
            source_path=route.source, destination_path=route.destination, tags=tag,
            message=json.dumps(extra) if extra else None,
        )

    recovered_failure = event(push, completed_id, 'completed-map-run', 'failed', 'transfer',
                              timedelta(hours=1, minutes=5), 'resolved')
    records = [
        event(pull, flight_id, "panel-flight", "completed", "promotion", timedelta(minutes=2), "priority"),
        event(push, flight_id, "panel-flight", "started", "transfer", timedelta(seconds=6), "priority", {
            "request_id": "b" * 64, "progress": {"bytes_done": 25, "bytes_total": 100, "files_total": 1234},
        }),
        event(parallel, str(uuid.uuid4()), "panel & parallel", "started", "cleanup", timedelta(seconds=5), "priority"),
        event(inbound, str(uuid.uuid4()), "panel-return", "started", "transfer", timedelta(seconds=4), "return", {
            "progress": {"files_total": 0},
        }),
        event(inbound, str(uuid.uuid4()), "panel-stale", "started", "transfer", timedelta(minutes=3), "priority"),
        event(pull, completed_id, "completed-map-run", "completed", "cleanup", timedelta(hours=2), "resolved"),
        recovered_failure,
        replace(recovered_failure, event_id=str(uuid.uuid4())),
        event(push, completed_id, "completed-map-run", "completed", "cleanup", timedelta(hours=1), "resolved"),
        event(finish, completed_id, "completed-map-run", "completed", "cleanup", timedelta(minutes=30), "resolved"),
        event(push, str(uuid.uuid4()), "completed-push", "completed", "cleanup", timedelta(minutes=28), "resolved"),
        event(pull, failed_id, "failed-map-run", "completed", "cleanup", timedelta(minutes=12), "resolved"),
        event(push, failed_id, "failed-map-run", "failed", "promotion", timedelta(minutes=10), "resolved"),
        event(push, str(uuid.uuid4()), "old-failure", "failed", "transfer", timedelta(hours=49), "archive"),
        event(finish, str(uuid.uuid4()), "recent-panel", "completed", "cleanup", timedelta(hours=23), "archive"),
        event(finish, str(uuid.uuid4()), "yesterday-panel", "completed", "cleanup", timedelta(hours=25), "archive"),
        event(pull, str(uuid.uuid4()), "waiting-panel", "completed", "cleanup", timedelta(hours=26), "archive"),
        event(finish, str(uuid.uuid4()), "older-panel", "completed", "cleanup", timedelta(hours=49), "archive"),
        event(disabled, retired_id, "retired-panel", "completed", "cleanup", timedelta(hours=49), "archive"),
    ]
    spool = tmp_path / "map-events.tsv"
    spool.write_text(EVENT_HEADER + "\n" + "\n".join(map(event_to_tsv_row, records)) + "\n")
    ingest_event_spool(url, spool)
    scheduler = tmp_path / "scheduler"
    scheduler.mkdir()
    snapshot = scheduler / "status.json"
    stamp = current.isoformat().replace("+00:00", "Z")
    report = dict(
        schema_version=1, runtime_id="prod", observed_at_utc=stamp, enabled=True, dispatcher_pid=7,
        max_concurrent_transfers=2, discovery_interval_seconds=120, routes=[
            dict(transfer_identifier=name, state=state, last_scanned_at_utc=None, next_due_at_utc=stamp,
                 started_at_utc=stamp if pid else None, worker_pid=pid)
            for name, state, pid in [("pull", "running", 8), ("push", "running", 9),
                                     ("parallel", "failed", None), ("return", "due", None),
                                     ("disabled", "failed", None)]
        ],
    )
    snapshot.write_text(json.dumps(report))
    page = app.respond("/")[2]
    before_recent, recent = page.split('<section id="recent">', 1)
    before_active, active = before_recent.split('<section id="current">', 1)
    diagram, scans = before_active.split('<section id="scanning">', 1)
    assert diagram.count('class="map-select map-node"') == 4
    assert 'aria-label="disabled"' not in diagram and 'retired.example' not in diagram
    assert 'aria-live="polite">6 routes</span>' in diagram
    assert 'retired.example' in app.respond(f'/runs/{retired_id}')[2]
    for index, label in enumerate(("Sequencers", "Calc", "uGerm", "SSI Compute")):
        assert f'aria-label="{label}" data-node-id="{index}"' in diagram
    forward = diagram.split('aria-label="push" data-route-id="', 1)[1].split('>', 1)[0]
    returning = diagram.split('aria-label="return" data-route-id="', 1)[1].split('>', 1)[0]
    assert 'data-source="1" data-target="3"' in forward
    assert 'data-source="3" data-target="1"' in returning
    assert 'aria-description="Sequencers → Calc · Scanning"' in diagram
    assert 'data-control-scope="routes"' not in diagram
    assert 'panel-flight</a> <time' in diagram
    assert 'class="map-flow-grid map-flow-top"' in diagram
    assert '<summary>Sequencers <span>1</span></summary>' in diagram
    assert '<summary>KMA routes <span>1</span></summary>' in diagram
    assert '<span>Successes · last 48 hours</span><strong>4</strong>' in diagram
    assert '<span>Failures · last 48 hours</span><strong>2</strong>' in diagram
    assert '<span>Active transfers</span><strong>3</strong>' in diagram
    assert diagram.index('class="metrics"') < diagram.index('class="map-flow-grid map-flow-top"')
    pull_step = diagram.split('aria-label="pull" data-route-id="', 1)[1].split('data-route-step="', 1)[1].split('"', 1)[0]
    scan_cell = scans.split(f'class="map-flow-runs" data-map-step="{pull_step}">', 1)[1].split('</ul>', 1)[0]
    assert '<h2>Scanning</h2>' in scans and '<strong>pull</strong>' in scan_cell
    assert scans.count('class="map-transfer scanning"') == 1
    assert '<strong>Scanning</strong><small>Sequencers → Calc</small>' in diagram
    assert active.count('class="map-transfer active"') == 3
    assert 'data-map-layer' not in active
    forward_step = forward.split('data-route-step="', 1)[1].split('"', 1)[0]
    reverse_step = returning.split('data-route-step="', 1)[1].split('"', 1)[0]
    failed_scan_cell = scans.split(f'class="map-flow-runs" data-map-step="{forward_step}">', 1)[1].split('</ul>', 1)[0]
    assert '<li class="map-transfer scan-failed"><strong>parallel</strong><small>Last scan failed</small>' in failed_scan_cell
    assert scans.count('class="map-transfer scan-failed"') == 1
    header = diagram.split(f'class="map-flow-step" data-map-step="{forward_step}">', 1)[1]
    header = header.split('class="map-flow-step"', 1)[0]
    assert 'map-flow-arrow active' in header and 'map-flow-arrow completed' in header
    assert 'Calc → SSI Compute' in header and 'map-flow-arrow idle' in diagram
    forward_runs = active.split(f'class="map-flow-runs" data-map-step="{forward_step}">', 1)[1].split('</ul>', 1)[0]
    reverse_runs = active.split(f'class="map-flow-runs" data-map-step="{reverse_step}">', 1)[1].split('</ul>', 1)[0]
    assert 'panel-flight' in forward_runs and 'panel &amp; parallel' in forward_runs
    assert 'panel-return' in reverse_runs and 'panel-return' not in forward_runs
    assert 'panel-stale' not in active
    measured = forward_runs.split('<strong>panel-flight</strong>', 1)[1].split('</summary>', 1)[0]
    assert '<small>25 B / 100 B · 1,234 files</small>' in measured
    unmeasured = forward_runs.split('<strong>panel &amp; parallel</strong>', 1)[1].split('</summary>', 1)[0]
    assert unmeasured == '<small>parallel</small>'
    files_only = reverse_runs.split('<strong>panel-return</strong>', 1)[1].split('</summary>', 1)[0]
    assert files_only == '<small>return</small><small>0 files</small>'
    assert 'aria-label="25.0% transferred"' in active
    journey = active.split('>panel-flight', 1)[1].split('<ol class="journey"', 1)[1].split("</ol>", 1)[0]
    assert journey.index('Sequencers → Calc') < journey.index('Calc → SSI Compute') < journey.index('finish · delivered')
    assert '<li class="journey-stage completed">' in journey
    assert '<li class="journey-stage active"><span class="stage-status">Transferring' in journey
    assert '<li class="journey-stage upcoming"><span class="stage-status">Awaiting observation' in journey
    assert 'remote' not in journey and 'disabled' not in journey
    recent = recent.split("</section>", 1)[0]
    assert 'Last 24 hours' in recent and 'recent-panel' in recent
    assert 'yesterday-panel' not in recent and 'older-panel' not in recent
    assert f'href="/runs/{completed_id}">completed-map-run</a>' in recent
    assert '<small class="run-route-group">Sequencers · pull</small>' in recent
    completed_forward = recent.split(f'class="map-flow-runs" data-map-step="{forward_step}">', 1)[1].split('</ul>', 1)[0]
    assert 'completed-push' in completed_forward and 'completed-map-run' not in completed_forward
    assert 'failed-map-run' not in recent
    assert 'panel-flight' not in recent and 'title="Completed ' in recent and ' UTC"' in recent
    filtered = app.respond("/", "tag=archive")[2].split('<section id="recent">', 1)[0]
    assert 'value="archive" selected' in filtered and 'value="priority"' in filtered
    assert '<span>Successes · last 48 hours</span><strong>2</strong>' in filtered
    assert 'aria-description="Calc → SSI Compute · Transfer in progress"' in filtered
    assert "panel-flight" not in filtered
    assert 'map-flow-arrow active' not in filtered
    admin = app.respond("/admin", authorization=basic)[2]
    assert f'data-control-scope="requests" data-control-target="{"b" * 64}"' in admin
    assert 'data-control-scope="routes" data-control-target="push"' in admin
    assert 'data-control-scope="routes" data-control-target="remote"' not in admin

    report['observed_at_utc'] = (current - timedelta(minutes=5)).isoformat()
    snapshot.write_text(json.dumps(report))
    stale_scans = app.respond('/')[2].split('<section id="scanning">', 1)[1].split('</section>', 1)[0]
    assert 'No current scans or scan failures reported.' in stale_scans


def test_one_route_incident_until_recovery_and_fresh_acknowledgement(tmp_path, monkeypatch):
    now = datetime.now(timezone.utc).replace(microsecond=0)

    def ago(seconds):
        return (now - timedelta(seconds=seconds)).isoformat().replace('+00:00', 'Z')

    monkeypatch.setattr('landingzones.monitoring_service._queried_at_utc', lambda: ago(0))
    url = f'sqlite:///{tmp_path / "report.sqlite"}'
    token = tmp_path / 'token'
    token.write_text('a' * 32)
    token.chmod(0o600)
    app = MonitoringApplication(url, tmp_path, ['local'], token, 'host')
    auth = 'Bearer ' + 'a' * 32
    definition = TransferDefinition(identifier='Return', flow_group='return', runtime_id='local',
                                    system='host', user='user', source='/src', destination='/dest')
    sync_transfer_definitions(url, [definition])
    events = [create_transfer_event('Return', system, 'local', 'user', 'completed', 'cleanup',
                                    flow_group='return', run_id=str(uuid.uuid4()), attempt_id=str(uuid.uuid4()), run_name='previous',
                                    event_time_utc=ago(age)) for system, age in [('host', 200000), ('other', 5)]]
    spool = tmp_path / 'events.tsv'
    spool.write_text(EVENT_HEADER + '\n' + '\n'.join(map(event_to_tsv_row, events)) + '\n')
    ingest_event_spool(url, spool)
    folder = tmp_path / 'scheduler'
    folder.mkdir()
    route = dict(transfer_identifier='return', state='failed', last_scanned_at_utc=ago(70),
                 last_success_at_utc=ago(5400), failed_since_utc=ago(3600), worker_pid=None,
                 next_due_at_utc=ago(-60), started_at_utc=None)
    snapshot = dict(schema_version=1, runtime_id='local', observed_at_utc=ago(0), enabled=True,
                    dispatcher_pid=7, max_concurrent_transfers=2, discovery_interval_seconds=600, routes=[route])

    def refresh(**changes):
        route.update(changes)
        (folder / 'status.json').write_text(json.dumps(snapshot))
        return json.loads(app.respond('/api/scheduler')[2])['scheduler']['routes'][0]

    def attention():
        return app.respond('/')[2].split('<section id="attention">')[1].split('</section>')[0]

    assert 'incident' not in refresh()
    assert 'incident' not in refresh(failed_since_utc=ago(3599))
    first = refresh(failed_since_utc=ago(3601))
    assert first['last_transfer_at_utc'] == ago(200000)
    assert attention().count('Route check failed for') == 1
    assert 'Last completed transfer' in attention() and 'Last successful check' in attention()
    assert 'Last successful check' in app.respond('/')[2].split('<section id="scanning">')[1].split('</section>')[0]
    key = first['incident']['id']
    assert refresh(last_scanned_at_utc=ago(5), state='running', started_at_utc=ago(3))['incident']['id'] == key
    action = json.dumps(dict(scope='acknowledged', action='acknowledge', target=key))
    assert app.operate('', action)[0] == 401
    assert app.operate(auth, action)[0] == 200
    assert 'Route check failed for' not in attention()
    assert 'incident' not in refresh(state='scheduled', failed_since_utc=None, started_at_utc=None)
    assert refresh(state='failed', failed_since_utc=ago(3602))['incident']['id'] != key
    assert 'Route check failed for' in attention()
    assert 'incident' not in refresh(state='held')
    snapshot['observed_at_utc'] = ago(600)
    assert 'incident' not in refresh(state='failed')


def test_long_worker_requires_silence_and_a_live_scheduler():
    from landingzones.scheduler_status import annotate_routes
    now = datetime.now(timezone.utc)
    started = (now - timedelta(hours=5)).isoformat()
    recent = (now - timedelta(minutes=1)).isoformat()
    rows = [dict(transfer_identifier=name, state='running', started_at_utc=started, failed_since_utc=None)
            for name in ('silent', 'busy', 'slow')]
    status = dict(runtime_id='test', observation='recent', enabled=True, routes=rows)
    annotate_routes(status, {'busy': (None, recent), 'slow': (None, started)}, now)
    assert rows[0]['incident']['reason'] == 'No worker response'
    assert 'incident' not in rows[1]
    assert rows[2]['incident']['id'] != rows[0]['incident']['id']
