"""Validated configuration for the first Python-owned transfer paths."""
import csv
from dataclasses import asdict, dataclass, replace
import os
from pathlib import Path
import pwd
import re
import socket
from urllib.parse import urlsplit

import yaml

from .package import READY_MARKER, is_metadata


@dataclass(frozen=True)
class Step:
    identifiers: str
    runtime_id: str
    system: str
    users: str
    flow_group: str
    step_order: int
    source: str
    destination: str
    adapter: str
    operation: str
    credential_ref: str = ''
    verification: str = 'checksum'
    readiness_policy: str = 'producer_marker'
    max_attempts: int = 3
    admission_policy: str = 'strict'
    publication_group: str = ''
    publication_directory_mode: str = ''
    archive_handoff_label: bool = False
    readiness_marker: str = ''
    tar_payload: str = ''

    @property
    def required_marker(self):
        if self.readiness_policy == 'marker_file':
            return self.readiness_marker
        return READY_MARKER if self.readiness_policy == 'producer_marker' else None

    @property
    def rsync_source_pull(self):
        return (self.adapter == 'rsync' and self.source.startswith('ssh://')
                and '://' not in self.destination)

    @property
    def rsync_destination_push(self):
        return self.adapter == 'rsync' and self.destination.startswith('sftp://')

    @property
    def batched_publication(self):
        return self.rsync_destination_push and bool(self.publication_group or self.operation == 'move')

    @property
    def durable_remote_publication(self):
        return self.adapter == 'sftp' or self.rsync_destination_push

    @property
    def applies_publication_permissions(self):
        return bool(self.publication_group or self.publication_directory_mode)

    def publication_mode_for(self, directory):
        return int(self.publication_directory_mode or '0770', 8) if directory else 0o664

    def record(self):
        value = asdict(self)
        if not self.publication_group:
            del value['publication_group']
        if not self.publication_directory_mode:
            del value['publication_directory_mode']
        if not self.archive_handoff_label:
            del value['archive_handoff_label']
        if not self.readiness_marker:
            del value['readiness_marker']
        if not self.tar_payload:
            del value['tar_payload']
        return value


def name(value):
    if not isinstance(value, str) or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]{0,127}', value):
        raise ValueError('Payload name must be one safe path component')
    return value


def local_root(value):
    path = Path(value)
    if not path.is_absolute() or '..' in path.parts or any(c in str(path) for c in '\n\r\0'):
        raise ValueError('Expected an absolute local root without traversal')
    # Reject symlink roots and symlink ancestors, including paths not yet created.
    if path.resolve() != path:
        raise ValueError('Symlink or noncanonical root: ' + str(path))
    return str(path)


def resolve_local_endpoint(value, base=None):
    """Resolve trusted configured roots; payload paths still use local_root()."""
    if (not isinstance(value, str) or not value or '://' in value
            or any(c in value for c in '\n\r\0')):
        raise ValueError('Expected a configured local filesystem path')
    configured = Path(value)
    if '..' in configured.parts:
        raise ValueError('Configured local endpoints must not contain traversal')
    path = configured
    if not path.is_absolute():
        if base is None:
            raise ValueError('Relative local endpoints require local_path_base')
        path = Path(base) / path
    try:
        try:
            resolved = path.resolve(strict=True)
        except (FileNotFoundError, NotADirectoryError):
            # Keep unresolved tails for the caller's existence checks.
            resolved = path.resolve()
        local_root(str(resolved))
    except (OSError, RuntimeError) as exc:
        raise ValueError('Configured local endpoint cannot be resolved') from exc
    # Keep already-physical absolute spellings so existing receipt keys are stable.
    return value if configured.is_absolute() and configured == resolved else str(resolved)


def remote_url(value, scheme='sftp'):
    parsed = urlsplit(value)
    if (parsed.scheme != scheme or not parsed.hostname or not parsed.username
            or parsed.password or parsed.query or parsed.fragment or not parsed.path.startswith('/')
            or '..' in Path(parsed.path).parts or any(c in value for c in '\n\r\0')):
        raise ValueError('Expected sftp://user@host:port/absolute/root')
    if not re.fullmatch(r'[A-Za-z0-9_.-]+', parsed.username) or not re.fullmatch(r'[A-Za-z0-9_.:-]+', parsed.hostname):
        raise ValueError('Invalid remote account or hostname')
    return parsed


def load_settings(config_file, *, resolve_credentials=True, validate_context=True):
    """Load execution paths; read-only monitoring may inspect a different context."""
    path = Path(config_file).resolve()
    with path.open() as handle:
        settings = yaml.safe_load(handle)
    if not isinstance(settings, dict) or settings.get('execution_schema_version') != 1:
        raise ValueError('Python execution requires execution_schema_version: 1')
    for key, default in (('max_concurrent_transfers', 1), ('max_concurrent_discoveries', 3)):
        limit = settings.setdefault(key, default)
        if type(limit) is not int or not 1 <= limit <= 64:
            raise ValueError(f'{key} must be an integer from 1 to 64')
    if 'local_path_base' in settings:
        value = settings['local_path_base']
        if (not isinstance(value, str) or not value or '://' in value
                or any(c in value for c in '\n\r\0')):
            raise ValueError('local_path_base must name an existing directory')
        try:
            base = (path.parent / value).resolve(strict=True)
        except (OSError, RuntimeError) as exc:
            raise ValueError('local_path_base must resolve to an existing directory') from exc
        if not base.is_dir():
            raise ValueError('local_path_base must name an existing directory')
        settings['local_path_base'] = str(base)
    destinations = settings.get('exclusive_local_destinations', [])
    if not isinstance(destinations, list):
        raise ValueError('exclusive_local_destinations must be a list of local destination paths')
    settings['exclusive_local_destinations'] = [
        str(Path(resolve_local_endpoint(destination, settings.get('local_path_base'))))
        for destination in destinations
    ]
    rules = settings.setdefault('run_tag_rules', [])
    if not isinstance(rules, list):
        raise ValueError('run_tag_rules must be a list')
    heartbeats = settings.setdefault('transfer_heartbeats', {})
    if not isinstance(heartbeats, dict) or any(
        not isinstance(route, str) or not route or type(interval) is not int or interval < 1
        for route, interval in heartbeats.items()
    ):
        raise ValueError('transfer_heartbeats must map connection names to positive intervals in seconds')
    for rule in rules:
        if (not isinstance(rule, dict) or set(rule) - {'tag', 'name_glob', 'file_exists'}
                or not re.fullmatch(r'[a-z0-9][a-z0-9_.-]{0,63}', str(rule.get('tag', '')))
                or not (rule.get('name_glob') or rule.get('file_exists'))):
            raise ValueError('Run tag rules require a tag and a name_glob or file_exists condition')
        for key in ('name_glob', 'file_exists'):
            if key not in rule:
                continue
            value = rule[key]
            if not isinstance(value, str) or not value or any(char in value for char in '\0\n\r'):
                raise ValueError('Run tag condition must be a nonempty string')
            if key == 'file_exists' and any(part in ('', '.', '..') for part in value.split('/')):
                raise ValueError('Run tag file_exists must be a package-relative path')
    for key in ('transfers_file', 'state_dir', 'event_spool'):
        value = Path(settings[key])
        settings[key] = str((path.parent / value).resolve()) if not value.is_absolute() else str(value)
    credentials = settings.get('credentials', {}) if resolve_credentials else {}
    for credential in credentials.values():
        for key in ('private_key_file', 'known_hosts_file'):
            if key not in credential:
                continue  # ENA credentials and unused adapters have different fields.
            value = Path(credential[key])
            credential[key] = str((path.parent / value).resolve()) if not value.is_absolute() else str(value)
    context = settings['execution_context']
    if validate_context and context != {'system': socket.gethostname(), 'user': pwd.getpwuid(os.geteuid()).pw_name}:
        raise ValueError('Execution context must match the actual local hostname and effective user')
    if not settings.get('runtime_ids'):
        raise ValueError('Explicit runtime_ids are required')
    return settings


def load_steps(settings, *, validate_credentials=True):
    selected = []
    identities = set()
    heartbeat_routes = set(settings.get('transfer_heartbeats', {}))
    with open(settings['transfers_file']) as handle:
        rows = csv.DictReader((line for line in handle if not line.startswith('#')), delimiter='\t')
        for row in rows:
            if None in row or any(v is None for v in row.values()):
                raise ValueError('Malformed transfer table')
            if row.get('executor', 'legacy') != 'python':
                continue
            if (heartbeat_routes and row.get('runtime_id') in settings['runtime_ids']
                    and (row.get('system'), row.get('users')) == (settings['execution_context']['system'],
                                                                  settings['execution_context']['user'])):
                heartbeat_routes.discard(row.get('flow_group'))
            if row.get('enabled', '').upper() != 'TRUE' or row['runtime_id'] not in settings['runtime_ids']:
                continue
            if (row['system'], row['users']) != (settings['execution_context']['system'], settings['execution_context']['user']):
                raise ValueError('Selected route is owned by another execution context')
            values = {key: row[key] for key in Step.__dataclass_fields__ if row.get(key)}
            values['step_order'] = int(values['step_order'])
            values['max_attempts'] = int(values.get('max_attempts', 3))
            archive_label = values.pop('archive_handoff_label', 'false').lower()
            if archive_label not in ('true', 'false'):
                raise ValueError('archive_handoff_label requires TRUE or FALSE')
            values['archive_handoff_label'] = archive_label == 'true'
            step = Step(**values)
            identity = (step.runtime_id, step.identifiers)
            if identity in identities:
                raise ValueError('Duplicate step identity')
            identities.add(identity)
            if step.adapter not in ('local', 'rsync', 'sftp', 'ena') or step.operation not in ('copy', 'move'):
                raise ValueError('Unsupported adapter or operation')
            if step.adapter == 'ena':
                if step.flow_group in settings.get('transfer_heartbeats', {}):
                    raise ValueError('A transfer heartbeat requires a filesystem destination')
                if step.archive_handoff_label:
                    raise ValueError('Handoff label archiving requires a folder destination')
                if step.operation != 'copy' or step.verification != 'checksum':
                    raise ValueError('ENA requires copy with checksum verification; uploads are not archival completion')
                if '://' in step.source or not step.destination.startswith('ena://'):
                    raise ValueError('ENA requires a local source and an ena:// destination')
                # Credentials are required only when this optional adapter is selected.
            if step.verification not in ('checksum', 'size') or step.max_attempts < 1:
                raise ValueError('Invalid verification or attempt policy')
            if row.get('destination_exists', 'fail') not in ('', 'fail'):
                raise ValueError('Only destination_exists=fail is supported')
            if step.admission_policy not in ('strict', 'relabel'):
                raise ValueError('Unsupported admission policy')
            if step.publication_directory_mode:
                if step.publication_directory_mode not in ('0770', '0775', '2770', '2775'):
                    raise ValueError('publication_directory_mode must be 0770, 0775, 2770 or 2775')
                if not step.publication_group and (step.adapter not in ('local', 'rsync') or '://' in step.destination):
                    raise ValueError('publication_directory_mode without a publication group requires a local destination')
            if step.readiness_policy not in ('producer_marker', 'managed_ready', 'marker_file'):
                raise ValueError('Unsupported readiness policy; archive routes must remain legacy')
            marker = step.readiness_marker
            if step.readiness_policy == 'marker_file':
                if (not re.fullmatch(r'[^/\\\x00-\x1f\x7f]+', marker) or marker != marker.strip()
                        or len(marker.encode('utf-8')) > 255 or marker in ('.', '..')
                        or (marker != READY_MARKER and is_metadata(marker))):
                    raise ValueError('readiness_marker must be one non-reserved filename at the root of the run folder')
            elif marker:
                raise ValueError('readiness_marker requires readiness_policy=marker_file')
            if step.tar_payload not in ('', 'pack', 'unpack'):
                raise ValueError('tar_payload must be pack or unpack')
            if step.tar_payload == 'pack' and (not step.rsync_destination_push or step.operation != 'copy'):
                raise ValueError('tar_payload=pack requires a local-to-remote rsync copy')
            if step.tar_payload == 'unpack' and (step.adapter != 'local'
                                                or '://' in step.source or '://' in step.destination):
                raise ValueError('tar_payload=unpack requires a local source and destination')
            if step.publication_group and (step.adapter not in ('local', 'rsync', 'sftp') or step.destination.startswith('ssh://')
                                          or not re.fullmatch(r'[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}', step.publication_group)):
                raise ValueError('publication_group requires a valid group for a local or SFTP destination')
            if row.get('rsync_options') or any(row.get(field, '').upper() == 'TRUE' for field in ('is_entry_point', 'is_end_point')):
                raise ValueError('Python paths do not accept legacy archive preparation or rsync options')
            if row.get('trigger', '') not in ('', 'request', 'discovery'):
                raise ValueError('Python routes currently support explicit requests only')
            if row.get('source_port') or row.get('destination_port'):
                raise ValueError('Use a port in the SFTP URL; legacy port columns are unsupported')
            if step.source.startswith(('sftp://', 'ssh://')):
                remote_url(step.source, 'sftp' if step.source.startswith('sftp://') else 'ssh')
                if validate_credentials and step.credential_ref not in settings.get('credentials', {}):
                    raise ValueError('Missing source credential reference')
            else:
                step = replace(step, source=resolve_local_endpoint(step.source, settings.get('local_path_base')))
            if step.adapter == 'ena':
                pass  # ENA URL validation is lazy and belongs to the selected adapter.
            elif step.durable_remote_publication or step.destination.startswith('ssh://'):
                remote_url(step.destination, 'sftp' if step.durable_remote_publication else 'ssh')
                if step.rsync_destination_push and '://' in step.source:
                    raise ValueError('An rsync push requires a local source')
                if step.adapter not in ('sftp', 'rsync'):
                    raise ValueError('Remote destination requires sftp or rsync')
            else:
                step = replace(step, destination=resolve_local_endpoint(step.destination, settings.get('local_path_base')))
            if validate_credentials and (step.durable_remote_publication or step.destination.startswith('ssh://')) and step.credential_ref not in settings.get('credentials', {}):
                raise ValueError('Missing destination credential reference')
            selected.append(step)
    if heartbeat_routes:
        raise ValueError('Unknown transfer heartbeat connections: ' + ', '.join(sorted(heartbeat_routes)))
    groups = {}
    for step in selected:
        groups.setdefault(step.flow_group, []).append(step)
    # A flow group now selects one locally owned connection, not an itinerary.
    for group in groups.values():
        if len(group) != 1:
            raise ValueError('One connection per flow_group is required; split journey steps into independent groups')
    moves = {}
    for step in selected:
        source = step.source if step.source.startswith(('ssh://', 'sftp://')) else local_root(step.source)
        moves.setdefault(source, []).append(step)
    if any(len(group) > 1 and any(s.operation == 'move' for s in group) for group in moves.values()):
        raise ValueError('Conflicting shared-source move connections; use separate input folders')
    return groups
