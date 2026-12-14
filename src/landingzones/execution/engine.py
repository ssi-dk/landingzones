"""Independent connection execution with portable labels and local receipts."""
from contextlib import contextmanager
import copy
from dataclasses import replace
from datetime import datetime, timezone
from fnmatch import fnmatchcase
import hashlib
import json
from pathlib import Path
import shutil
import warnings

from landingzones.transfer_events import append_transfer_event, create_transfer_event, new_identifier
from landingzones.transfer_definitions import normalize_tags
from landingzones.operator_state import OperatorState, SOURCE_CHANGED, TransferInterrupted, rescan_attempt
from .adapters import adapter, manifest, matches
from .model import Step, load_settings, load_steps, local_root, name, resolve_local_endpoint
from .package import ARCHIVED_LABEL, HOLD_MARKER, LABEL, admit, version
from . import payload_archive
from .route_heartbeat import check_due_heartbeat
from .source import Source
from .progress import Progress, phase_heartbeat
from .storage import StateStore, TransferBusy


def now():
    return datetime.now(timezone.utc).isoformat()


def _matches_receipt(existing, plan):
    keys = [plan['receipt_key']]
    if existing['status'] == 'completed':
        keys.extend(plan['previous_copy_keys'])
    previous_key = existing.get('receipt_key')
    if previous_key in keys:
        return True
    if (not previous_key or plan['connection']['verification'] != 'size'
            or not matches(existing['manifest'], plan['manifest'], 'size')):
        return False
    # The change from checksums to sizes can change the version of an unlabelled
    # retained source. Do not publish it again under a different request key.
    previous = json.loads(previous_key)
    for key in keys:
        candidate = json.loads(key)
        candidate[6] = previous[6]
        if candidate == previous:
            return True
    return False


class Executor:
    def __init__(self, config_file):
        self.settings = load_settings(config_file)
        self.store = StateStore(self.settings['state_dir'], self.settings['max_concurrent_transfers'],
                                self.settings['max_concurrent_discoveries'])
        self.operator = OperatorState(self.store.root)

    @staticmethod
    def _read_receipt(path):
        state = json.loads(path.read_text())
        if state.get('schema_version') != 2:
            raise ValueError('Legacy request state needs explicit migration; use a separate state directory')
        return state

    @staticmethod
    def _connection(request):
        group = request.get('connection')
        if 'deliveries' in request:
            if group or not isinstance(request['deliveries'], list) or len(request['deliveries']) != 1 or set(request['deliveries'][0]) != {'flow_group'}:
                raise ValueError('Select exactly one connection; coordinated recipients are deferred')
            group = request['deliveries'][0]['flow_group']
        if not isinstance(group, str) or not group:
            raise ValueError('Unknown configured connection')
        return group

    @contextmanager
    def _route(self, connection, *, step=None, intake_source=None):
        # The route lock stabilizes its outstanding receipts while we also guard
        # their recorded endpoints; a prior configuration or intake can differ.
        with self.store.locked(connection):
            pending = []
            endpoints = {step.source, step.destination} if step is not None else set()
            if intake_source is not None:
                endpoints.add(str(Path(local_root(intake_source)).parent))
            for path in sorted(self.store.root.glob('*.json')):
                state = self._read_receipt(path)
                if state['status'] not in ('completed', 'cancelled') and state['deliveries'][0]['flow_group'] == connection:
                    pending.append(state)
                    for work in self._work(state):
                        endpoints.update((work['definition']['source'], work['definition']['destination']))
            with self.store.queues(endpoints):
                yield pending

    def preflight(self, request):
        return self._preflight(request)

    def _preflight(self, request, observed=None, rescan_label=None):
        if not isinstance(request, dict) or set(request) - {'idempotency_key', 'payload_name', 'connection', 'deliveries', 'intake', 'itinerary', 'adapter_options'}:
            raise ValueError('Unsupported request fields')
        key = request.get('idempotency_key')
        if not isinstance(key, str) or not key:
            raise ValueError('idempotency_key is required')
        payload = name(request['payload_name'])
        group = self._connection(request)
        groups = load_steps(self.settings)
        if group not in groups:
            raise ValueError('Unknown configured connection')
        step = groups[group][0]
        remote_destination = step.destination.startswith(('ssh://', 'sftp://', 'ena://'))
        if remote_destination and step.operation == 'move' and not step.durable_remote_publication:
            raise ValueError('Remote destination move requires durable publication support; use copy or a legacy route')
        if step.adapter == 'sftp' and step.operation == 'move' and step.source.startswith(('ssh://', 'sftp://')):
            raise ValueError('SFTP destination moves require a local source')
        if not remote_destination:
            local_root(step.destination)
            if not Path(step.destination).is_dir():
                raise ValueError('Destination root must exist')
        intake = request.get('intake')
        intake_step = None
        admission_step = step
        if intake:
            if not isinstance(intake, dict) or set(intake) != {'source_path', 'input_root', 'operation'}:
                raise ValueError('Intake requires source_path, input_root and operation')
            if (step.source.startswith(('ssh://', 'sftp://'))
                    or Path(resolve_local_endpoint(intake['input_root'], self.settings.get('local_path_base'))) != Path(step.source)
                    or intake['operation'] not in ('copy', 'move')):
                raise ValueError('Intake must match a configured same-server input')
            source = Path(local_root(intake['source_path']))
            if source.name != payload:
                raise ValueError('Intake folder basename must equal payload_name')
            if source != Path(step.source) / payload:
                intake_step = replace(step, identifiers='intake:' + step.identifiers, source=str(source.parent), destination=step.source,
                                      adapter='local', operation=intake['operation'],
                                      readiness_policy='marker_file' if step.readiness_marker else 'producer_marker',
                                      publication_group='', publication_directory_mode='', archive_handoff_label=False,
                                      tar_payload='')
                admission_step = intake_step
        for work in ([intake_step] if intake_step else []) + [step]:
            if not work.source.startswith(('ssh://', 'sftp://')) and not work.destination.startswith(('ssh://', 'sftp://', 'ena://')):
                source = Path(local_root(work.source)) / payload
                destination = Path(local_root(work.destination)) / payload
                if source == destination or source in destination.parents or destination in source.parents:
                    raise ValueError('Source and destination overlap')
        options = request.get('adapter_options', {})
        if not isinstance(options, dict):
            raise ValueError('adapter_options must be an object')
        transport = adapter(step, self.settings)  # Construction never opens a connection.
        if options and not hasattr(transport, 'prepare_request'):
            raise ValueError('This adapter does not support request options')
        if observed is None:
            with Source(admission_step, self.settings) as source:
                if source.held(payload):
                    raise ValueError('Package is held by ' + HOLD_MARKER)
                if not source.ready(payload):
                    raise ValueError(f'Producer completion marker {admission_step.required_marker} is required')
                contents, previous = source.inspect(payload), source.label(payload)
                archived = source.archived_label(payload) if previous is None else None
        else:
            # Discovery already read this inventory and label while holding the
            # route guards. Transfer checks the source again before sending bytes.
            contents, previous, archived = observed
        source_label = previous
        if rescan_label is not None:
            accepted_source = rescan_label.get('source_metadata')
            if previous is not None and previous != accepted_source and (
                not isinstance(previous, dict) or previous.get('package_id') != rescan_label['package_id']
                or previous.get('transfer_run_id', rescan_label['transfer_run_id']) != rescan_label['transfer_run_id']
            ):
                raise ValueError('Source now carries a different package identity')
            previous = dict(rescan_label, manifest=contents, content_version=version(contents))
        label = admit(contents, previous, step.admission_policy, request.get('itinerary'),
                      verification=step.verification)
        if step.tar_payload == 'unpack':
            archive = payload_archive.handoff_manifest(previous, contents)
            if archive is not None:
                label['tar_payload'] = archive
        if archived is not None:
            label['source_metadata'] = {'archived_handoff_label': archived}
        previous_tags = label.get('tags', [])
        if not isinstance(previous_tags, list) or not all(isinstance(tag, str) for tag in previous_tags):
            raise ValueError('Package tags must be a list of strings')
        tags = normalize_tags(previous_tags + [
            rule['tag'] for rule in self.settings['run_tag_rules']
            if fnmatchcase(payload, rule.get('name_glob', '*'))
            and ('file_exists' not in rule or contents.get(rule['file_exists'], {}).get('kind') == 'file')
        ])
        if tags:
            label['tags'] = list(tags)
        adapter_request = transport.prepare_request(options, contents) if hasattr(transport, 'prepare_request') else {}
        # An unlabelled package has a stable local admission key until it receives a label.
        identity = (source_label.get('package_id') if isinstance(source_label, dict)
                    and source_label.get('package_id') == label['package_id'] else None)
        receipt_parts = [step.runtime_id, step.identifiers, step.source, step.destination, step.operation,
                         identity, label['content_version'], payload]
        # Retained copies already delivered by an ungrouped route must not be
        # submitted again just because new deliveries now inherit a group.
        previous_copy_keys = []
        if step.operation == 'copy' and step.publication_directory_mode and not adapter_request:
            previous_copy_keys.append(json.dumps(receipt_parts, sort_keys=True))
        if step.operation == 'move' and step.rsync_destination_push:
            # Keep completed copies discoverable as history after changing a route to a move.
            copy_parts = [*receipt_parts[:4], 'copy', *receipt_parts[5:]]
            previous_copy_keys.append(json.dumps(copy_parts, sort_keys=True))
            if step.publication_group:
                copy_parts.append({'publication_group': step.publication_group})
                previous_copy_keys.append(json.dumps(copy_parts, sort_keys=True))
        if step.publication_group:
            receipt_parts.append({'publication_group': step.publication_group})
        # Preserve existing receipt identities for routes without external submissions.
        if adapter_request:
            receipt_parts.append(adapter_request)
        receipt_key = json.dumps(receipt_parts, sort_keys=True)
        return {'payload_name': payload, 'manifest': contents, 'label': label,
                'receipt_key': receipt_key, 'previous_copy_keys': previous_copy_keys,
                'connection': step.record(), 'adapter_request': adapter_request,
                'intake': intake_step.record() if intake_step else None}

    def submit(self, request):
        if self.store.limit == 1:
            with self.store.locked():
                return self._submit(request)
        group = self._connection(request)
        step = load_steps(self.settings).get(group, [None])[0]
        intake = request.get('intake') or {}
        if not isinstance(intake, dict):
            raise ValueError('Invalid intake')
        with self._route(group, step=step, intake_source=intake.get('source_path')):
            return self._submit(request)

    def _submit(self, request, observed=None):
        if self.operator.admission(self._connection(request)):
            raise TransferBusy('Operator has held admission on this route')
        serialized = json.dumps(request, sort_keys=True)
        key = request.get('idempotency_key')
        if not isinstance(key, str) or not key:
            raise ValueError('idempotency_key is required')
        request_id = hashlib.sha256(key.encode()).hexdigest()
        if self.store.path(request_id).exists():
            state = self.store.read(request_id)
            self._validate_state(state)
            if state['request_content'] != serialized:
                raise ValueError('Idempotency key was already used for different content')
        else:
            plan = self._preflight(request, observed)
            for path in self.store.root.glob('*.json'):
                existing = json.loads(path.read_text())
                if _matches_receipt(existing, plan):
                    self._validate_state(existing)
                    return self._execute(existing)
            def work(definition):
                return {'definition': definition, 'step_id': new_identifier(), 'status': 'pending', 'attempts': [],
                        'attempt_limit': {phase: definition['max_attempts'] for phase in ('transfer', 'cleanup', 'promotion', 'submission')}}
            state = {'schema_version': 2, 'request_id': request_id, 'request_content': serialized,
                     'receipt_key': plan['receipt_key'], 'run_id': plan['label']['transfer_run_id'],
                     'payload_id': plan['label']['package_id'], 'payload_version': plan['label']['content_version'],
                     'payload_name': plan['payload_name'], 'manifest': plan['manifest'], 'label': plan['label'],
                     'adapter_request': plan['adapter_request'],
                     'total_bytes': sum(v.get('size', 0) for v in plan['manifest'].values()),
                     'context': self.settings['execution_context'], 'status': 'accepted', 'accepted_at': now(),
                     'intake': work(plan['intake']) if plan['intake'] else None,
                     'deliveries': [{'flow_group': plan['connection']['flow_group'], 'status': 'pending',
                                     'steps': [work(plan['connection'])]}]}
            try:
                self.store.create(state)
            except FileExistsError as exc:
                raise ValueError('Idempotency key was already used for different content') from exc
        return self._execute(state)

    def _validate_state(self, state):
        if state.get('schema_version') != 2:
            raise ValueError('Legacy request state needs explicit migration; use a separate state directory')
        if state['context'] != self.settings['execution_context']:
            raise ValueError('Request belongs to another execution context')

    def status(self, request_id):
        state = self.store.read(request_id)
        self._validate_state(state)
        end = state.get('completed_at', now())
        state['elapsed_seconds'] = (datetime.fromisoformat(end) - datetime.fromisoformat(state['accepted_at'])).total_seconds()
        return state

    def resume(self, request_id, retry_parked=False):
        recorded = self.store.read(request_id)
        self._validate_state(recorded)
        connection = recorded['deliveries'][0]['flow_group']
        if self.operator.admission(connection):
            raise TransferBusy('Operator has held admission on this route')
        with self.store.locked(connection):
            state = self.store.read(request_id)
            if state['deliveries'][0]['flow_group'] != connection:
                raise ValueError('Recorded route changed before resume')
            endpoints = [work['definition'][side] for work in self._work(state)
                         for side in ('source', 'destination')]
            with self.store.queues(endpoints):
                return self._resume(state, retry_parked)

    def _resume(self, state, retry_parked=False):
        self._validate_state(state)
        request_id = state['request_id']
        queued = self.operator.read().get('rescans', {}).get(request_id)
        if queued:
            if self.operator.admission(state['deliveries'][0]['flow_group']) or self._operator_instruction(state):
                return state
            attempt_id = queued['attempt_id']
            attempt = rescan_attempt(state)
            if attempt and attempt['attempt_id'] == attempt_id:
                try:
                    state = self._rescan(state)
                except (OSError, ValueError) as exc:
                    self.operator.finish_rescan(request_id, attempt_id, str(exc))
                    return state
            self.operator.finish_rescan(request_id, attempt_id)
        if retry_parked:
            for work in self._work(state):
                if work['status'] == 'parked':
                    work['status'] = 'pending'
                    for phase in work['attempt_limit']:
                        work['attempt_limit'][phase] = sum(a['phase'] == phase for a in work['attempts']) + work['definition']['max_attempts']
            self.store.save(state)
        return self._execute(state)

    def _rescan(self, state):
        state = copy.deepcopy(state)
        work = state['deliveries'][0]['steps'][0]
        attempt = work['attempts'][-1]
        request = json.loads(state['request_content'])
        recorded = Step(**work['definition'])
        configured = load_steps(self.settings).get(recorded.flow_group, [None])[0]
        if configured is None or any(getattr(configured, field) != getattr(recorded, field) for field in (
            'source', 'destination', 'operation', 'identifiers', 'runtime_id', 'system', 'users',
        )):
            raise ValueError('The configured route no longer matches the accepted endpoints and operation')
        plan = self._preflight(request, rescan_label=state['label'])
        with adapter(configured, self.settings) as transport:
            if transport.exists(state['payload_name']):
                raise ValueError('Destination conflict; the existing folder requires review')
        for path in self.store.root.glob('*.json'):
            if path == self.store.path(state['request_id']):
                continue
            if _matches_receipt(json.loads(path.read_text()), plan):
                raise ValueError('Another request already accepted this package inventory')
        accepted = datetime.now(timezone.utc).isoformat(timespec='microseconds').replace('+00:00', 'Z')
        attempt['rescan'] = {
            'event_id': new_identifier(), 'event_time_utc': accepted,
            'previous_content_version': state['payload_version'], 'previous_step_id': work['step_id'],
            'previous_definition': work['definition'],
        }
        work.update(definition=plan['connection'], status='pending', step_id=new_identifier(), rescan_warning_pending=True)
        work['attempt_limit'] = dict.fromkeys(work['attempt_limit'], configured.max_attempts)
        work['attempt_limit']['transfer'] += len(work['attempts'])
        state.update(manifest=plan['manifest'], label=plan['label'], receipt_key=plan['receipt_key'],
                     payload_version=plan['label']['content_version'], status='accepted',
                     total_bytes=sum(item.get('size', 0) for item in plan['manifest'].values()))
        state['deliveries'][0]['status'] = 'pending'
        self.store.save(state)
        return state

    def discover(self, connection):
        groups = load_steps(self.settings)
        if connection not in groups:
            raise ValueError('Unknown configured connection')
        step = groups[connection][0]
        if self.operator.admission(connection):
            return {'connection': connection, 'results': [], 'status': 'completed', 'held': True}

        scan_error = None
        scan = {}
        candidates = {}
        with self.store.discovering(connection):
            try:
                with Source(step, self.settings) as source:
                    candidates = {payload: self._waiting_reason(source, payload)
                                  for payload in source.names() if self._visible_for_pickup(source, payload)}
                scan = {'scanned_at': now(), 'folders': len(candidates),
                        'ready': sum(reason is None for reason in candidates.values())}
            except (ValueError, OSError) as exc:
                scan_error = exc

        try:
            with self._route(connection, step=step) as pending:
                interval = self.settings['transfer_heartbeats'].get(connection)
                if interval is not None and not self.operator.admission(connection):
                    check_due_heartbeat(step, self.settings, self.store.execution_lock, interval)
                result = self._discover(step, pending, candidates, scan_error)
        except TransferBusy as exc:
            if scan_error is not None:
                raise scan_error from exc
            result = {'connection': connection, 'results': [], 'status': 'deferred', 'reason': str(exc)}
        return dict(result, scan=scan) if scan else result

    @staticmethod
    def _visible_for_pickup(source, payload):
        return source.step.readiness_policy != 'marker_file' or source.ready(payload)

    @staticmethod
    def _waiting_reason(source, payload):
        if source.held(payload):
            return HOLD_MARKER
        if source.step.readiness_policy != 'marker_file' and not source.ready(payload):
            return 'producer readiness'
        return None

    def _discover(self, step, pending, candidates, scan_error):
        connection = step.flow_group
        results = []
        for state in pending:
            if self.operator.admission(connection):
                break
            results.append(self._resume(state))
        if self.operator.admission(connection):
            return {'connection': connection, 'results': results, 'status': 'completed', 'held': True}
        if scan_error is not None:
            raise scan_error
        if not candidates:
            status = 'blocked' if any(r['status'] in ('blocked', 'parked') for r in results) else 'completed'
            return {'connection': connection, 'results': results, 'status': status}
        with Source(step, self.settings) as source:
            resumed = {r['payload_name'] for r in results}
            for payload, waiting in candidates.items():
                if self.operator.admission(connection):
                    break
                try:
                    if payload in resumed or not self._visible_for_pickup(source, payload):
                        continue
                    waiting = waiting or self._waiting_reason(source, payload)
                    if waiting:
                        results.append({'payload_name': payload, 'status': 'waiting', 'reason': waiting})
                        continue
                    contents = source.inspect(payload)
                    fingerprint = version(contents)
                    label = source.label(payload)
                    archived = source.archived_label(payload) if label is None else None
                    identity = label.get('package_id', '') if isinstance(label, dict) else ''
                    token = json.dumps([step.record(), payload, fingerprint, identity], sort_keys=True)
                    request = {'idempotency_key': 'discovery:' + hashlib.sha256(token.encode()).hexdigest(),
                               'payload_name': payload, 'connection': connection}
                    results.append(self._submit(request, (contents, label, archived)))
                except TransferBusy:
                    if self.operator.admission(connection):
                        break
                    raise
                except (ValueError, OSError) as exc:
                    results.append({'payload_name': payload, 'status': 'blocked', 'reason': str(exc)})
        return {'connection': connection, 'results': results,
                'status': 'blocked' if any(r['status'] in ('blocked', 'parked') for r in results) else 'completed'}

    def reconcile(self, request_id, receipt_file, environment):
        """Import independently obtained submission evidence; never contact a service."""
        with self.store.locked():
            state = self.store.read(request_id)
            self._validate_state(state)
            work = state['deliveries'][0]['steps'][0]
            plan = state.get('adapter_request', {})
            if not work.get('published') or not plan or not work.get('submission'):
                raise ValueError('Only an attempted submission after delivery can be reconciled')
            if environment != plan.get('environment'):
                raise ValueError('Receipt environment must match the accepted submission')
            transport = adapter(Step(**work['definition']), self.settings)
            if not hasattr(transport, 'reconcile'):
                raise ValueError('This adapter does not support receipt reconciliation')
            with open(receipt_file, 'rb') as handle:
                raw = handle.read(4 * 1024 * 1024 + 1)
            if len(raw) > 4 * 1024 * 1024:
                raise ValueError('Submission receipt is too large')
            try:
                receipt_xml = raw.decode('utf-8')
            except UnicodeDecodeError:
                raise ValueError('Submission receipt must be UTF-8') from None
            result = transport.reconcile(plan, receipt_xml, work['submission'], lambda: self.store.save(state))
            work.update(result=result, status='completed', completed_at=now(),
                        reconciled_at=now(), receipt_sha256=hashlib.sha256(raw).hexdigest())
            self.store.save(state)
            attempt = next(a for a in reversed(work['attempts']) if a['phase'] == 'submission')
            self._event(state, work, attempt, 'completed', 'submission', 'Receipt reconciled locally')
            return self._execute(state)

    @staticmethod
    def _work(state):
        return ([state['intake']] if state['intake'] else []) + state['deliveries'][0]['steps']

    def _event(self, state, work, attempt, status, phase, message='', progress=None, heartbeat=False, rescan=None):
        step = Step(**work['definition'])
        details = {'request_id': state['request_id'], 'package_id': state['payload_id'],
                   'content_version': state['payload_version'], 'detail': message}
        if progress is not None:
            details['progress'] = progress
        if heartbeat:
            details['heartbeat'] = True
        if rescan:
            details['source_rescan'] = {'previous_content_version': rescan['previous_content_version']}
        event = create_transfer_event(step.identifiers, step.system, step.runtime_id, step.users, status, phase,
            event_id=rescan['event_id'] if rescan else None,
            event_time_utc=(rescan['event_time_utc'] if rescan else
                            datetime.now(timezone.utc).isoformat(timespec='microseconds').replace('+00:00', 'Z')),
            run_id=state['run_id'], attempt_id=attempt['attempt_id'], run_name=state['payload_name'],
            flow_group=step.flow_group, source_path=step.source, destination_path=step.destination,
            message=json.dumps(details), tags=','.join(state['label'].get('tags', [])))
        try:
            append_transfer_event(self.settings['event_spool'], event, durable=bool(rescan))
        except OSError as exc:
            warnings.warn('Transfer Event append failed: ' + str(exc))
            return False
        return True

    def _phase(self, state, work, phase, action):
        used = sum(a['phase'] == phase for a in work['attempts'])
        if used >= work['attempt_limit'][phase]:
            work['status'] = 'parked'
            self.store.save(state)
            return False
        attempt = {'attempt_id': new_identifier(), 'phase': phase, 'status': 'started', 'started_at': now()}
        work['attempts'].append(attempt)
        self.store.save(state)
        start = None
        if phase == 'transfer':
            start = Progress.totals(state)
        self._event(state, work, attempt, 'started', phase, progress=start)
        try:
            with phase_heartbeat(lambda: self._event(state, work, attempt, 'started', phase, heartbeat=True)):
                action()
            attempt.update(status='completed', finished_at=now())
            attempt['elapsed_seconds'] = (datetime.fromisoformat(attempt['finished_at']) - datetime.fromisoformat(attempt['started_at'])).total_seconds()
            self.store.save(state)
            return True
        except TransferInterrupted as exc:
            attempt.update(status='interrupted', finished_at=now())
            work['attempt_limit'][phase] += 1
            self._operator_stop(state, work, str(exc))
            return False
        except Exception as exc:
            attempt.update(status='failed', finished_at=now(), error=str(exc),
                           retryable=not isinstance(exc, (ValueError, FileExistsError)))
            work['status'] = 'parked' if not attempt['retryable'] or used + 1 >= work['attempt_limit'][phase] else 'failed'
            self.store.save(state)
            self._event(state, work, attempt, 'failed', phase, str(exc))
            return False

    def _operator_instruction(self, state):
        # Once cleanup or publication may have changed custody, finish recovery.
        if any(item.get('cleanup_intent') or item.get('promotion_intent') or item.get('cleaned')
               or item.get('published') or any(a['phase'] == 'cleanup' for a in item['attempts'])
               for item in self._work(state)):
            return ''
        return self.operator.request(state['deliveries'][0]['flow_group'], state['request_id'])

    def _operator_stop(self, state, work, command=None):
        command = self._operator_instruction(state) if command is None else command
        if not command:
            return False
        status = 'cancelled' if command == 'cancel' else 'paused'
        if state['status'] != status:
            state['status'] = state['deliveries'][0]['status'] = status
            self.store.save(state)
            if work['attempts']:
                self._event(state, work, work['attempts'][-1], 'waiting', 'transfer', 'Operator ' + status)
        return True

    def _execute_work(self, state, work):
        accepted = (work.get('published') and state.get('adapter_request')
                    and work.get('submission', {}).get('status') == 'accepted')
        if work['status'] == 'completed' or (work['status'] == 'parked' and not accepted):
            return
        step = Step(**work['definition'])
        source_step = step
        if step.verification == 'size' and any('sha256' in entry for entry in state['manifest'].values()):
            # Older size-copy receipts still accepted a full source checksum manifest.
            source_step = replace(step, verification='checksum')
        payload = state['payload_name']
        remote_move = step.durable_remote_publication and step.operation == 'move'
        label_name = ARCHIVED_LABEL if step.archive_handoff_label else LABEL

        def check_transfer_control():
            command = self._operator_instruction(state)
            if command:
                raise TransferInterrupted(command)

        # Each phase opens its own transport so connectivity failures are recorded.
        def transfer():
            with adapter(step, self.settings) as transport, Source(source_step, self.settings) as source:
                transport.execution_lock = self.store.execution_lock
                attempt = work['attempts'][-1]
                progress = Progress(state, lambda sample: self._event(
                    state, work, attempt, 'started', 'transfer', progress=sample), check_transfer_control)
                transport.progress = progress
                if step.rsync_source_pull:
                    source.transport.progress = progress
                stage = transport.stage_name(work['step_id'])
                if getattr(transport, 'publication_mode', 'rename') == 'rename' and transport.exists(payload):
                    raise FileExistsError('Destination conflict')
                check_transfer_control()
                if source.inspect(payload) != state['manifest']:
                    raise ValueError(SOURCE_CHANGED[0])
                cache = self.store.root / 'source-cache' / work['step_id']
                accepted = state['manifest']
                output = accepted
                label = copy.deepcopy(state['label'])
                if step.rsync_source_pull:
                    with transport.staging_directory(stage) as path:
                        with progress.copying():
                            source.transport.pull_directory(payload, path, accepted, self.store.execution_lock)
                elif step.tar_payload == 'pack':
                    if not source.ready(payload):
                        raise ValueError(f'Producer completion marker {step.required_marker} is required')
                    marker = step.required_marker if step.required_marker in accepted else None
                    local_root(str(cache))
                    if cache.exists():
                        shutil.rmtree(cache)
                    cache.mkdir(parents=True, mode=0o700)
                    try:
                        payload_archive.pack(source.root / payload, cache, accepted, marker, check_transfer_control)
                        output = manifest(cache, step.verification)
                        if marker and not matches({marker: output[marker]}, {marker: accepted[marker]}, step.verification):
                            raise ValueError(SOURCE_CHANGED[1])
                        check_transfer_control()
                        with progress.copying():
                            transport.push_directory(cache, stage, output, self.store.execution_lock)
                    finally:
                        shutil.rmtree(cache)
                    label['tar_payload'] = {'manifest': accepted, 'marker': marker}
                elif step.tar_payload == 'unpack' and 'tar_payload' in label:
                    archive = label.pop('tar_payload')
                    output = archive['manifest']
                    with transport.staging_directory(stage) as path:
                        with progress.copying():
                            payload_archive.unpack(source.root / payload, path, archive, accepted, check_transfer_control)
                elif step.rsync_destination_push:
                    with progress.copying():
                        transport.push_directory(source.root / payload, stage, accepted, self.store.execution_lock)
                else:
                    with progress.copying():
                        local = source.materialize(payload, cache, accepted)
                        transport.copy(local, stage, accepted)
                if source.inspect(payload) != accepted:
                    raise ValueError(SOURCE_CHANGED[1])
                if not matches(transport.inspect(stage), output, step.verification):
                    raise ValueError('Staging verification failed')
                if output is not accepted:
                    label.update(manifest=output, content_version=version(output))
                label['history'].append({'connection': step.flow_group, 'transfer_id': state['request_id'],
                                         'staged_at': now(), 'event': 'handoff_prepared'})
                itinerary = label.get('itinerary', [])
                observed = [h.get('connection') for h in label['history'] if isinstance(h, dict)]
                work['itinerary_status'] = ('unspecified' if not itinerary else
                    'on_plan' if observed == itinerary[:len(observed)] else 'discrepancy')
                transport.write_label(stage, label)
                if step.applies_publication_permissions and not step.durable_remote_publication:
                    transport.prepare_publication(stage, output)
                work['output_label'] = label
                if cache.exists():
                    shutil.rmtree(cache)
                progress.verified()
                work['staged'] = True
                work['status'] = 'staged'
                self.store.save(state)
        if not work.get('staged') and not self._phase(state, work, 'transfer', transfer):
            return
        if self._operator_stop(state, work):
            return
        published_manifest = work['output_label']['manifest'] if step.tar_payload else state['manifest']
        def clean():
            with adapter(step, self.settings) as transport, Source(source_step, self.settings) as source:
                stage = transport.stage_name(work['step_id'])
                if not matches(transport.inspect(stage), published_manifest, step.verification):
                    raise ValueError('Staging changed; cleanup refused')
                if step.applies_publication_permissions:
                    transport.prepare_publication(stage, published_manifest)
                if hasattr(transport, 'check_move_publication'):
                    transport.check_move_publication(stage, payload)
                work['cleanup_intent'] = True
                self.store.save(state)
                source.remove(payload, state['manifest'])
                work['cleaned'] = True
                self.store.save(state)
        if step.operation == 'move' and not remote_move and not work.get('cleaned') and not self._phase(state, work, 'cleanup', clean):
            return
        def publish():
            with adapter(step, self.settings) as transport:
                transport.execution_lock = self.store.execution_lock
                stage = transport.stage_name(work['step_id'])
                rename_publication = getattr(transport, 'publication_mode', 'rename') == 'rename'
                if transport.exists(stage):
                    if rename_publication and transport.exists(payload):
                        raise FileExistsError('Destination conflict')
                    if step.archive_handoff_label:
                        transport.archive_label(stage)
                    if step.batched_publication:
                        if step.archive_handoff_label:
                            transport.prepare_verified_publication(stage, published_manifest, work['output_label'], label_name)
                        else:
                            transport.prepare_verified_publication(stage, published_manifest, work['output_label'])
                    else:
                        if not matches(transport.inspect(stage), published_manifest, step.verification):
                            raise ValueError('Staging changed; publication refused')
                        if step.applies_publication_permissions or remote_move:
                            if step.archive_handoff_label:
                                transport.prepare_publication(stage, published_manifest, label_name)
                            else:
                                transport.prepare_publication(stage, published_manifest)
                    work['promotion_intent'] = True
                    self.store.save(state)
                    receipt = transport.promote(stage, payload)
                    if receipt is not None:
                        work['delivery_receipt'] = receipt
                elif not rename_publication:
                    raise ValueError('Verified upload directory is missing; completion cannot be inferred')
                elif not work.get('promotion_intent'):
                    raise ValueError('Private staging missing without publication intent')
                elif remote_move:
                    # Losing a rename acknowledgement is ambiguous if the consumer
                    # already collected the output. Retain the source for reconciliation.
                    if not transport.exists(payload) or transport.inspect(payload) != published_manifest:
                        raise ValueError('Remote delivery cannot be confirmed after interruption; source retained')
                    label = transport.read_file(transport.path(payload) + '/' + label_name)
                    if json.loads(label) != work['output_label']:
                        raise ValueError('Remote publication label changed; source retained')
                if remote_move:
                    transport.confirm_publication(stage)
                # Only this executor may remove its private stage. With durable intent,
                # its disappearance proves rename, even if the consumer removed output.
                work.update(status='published', published=True, verified=True)
                self.store.save(state)
        if not work.get('published'):
            if not self._phase(state, work, 'promotion', publish):
                return
            attempt = work['attempts'][-1]
            self._event(state, work, attempt, 'delivered', 'promotion')
        if remote_move and not work.get('cleaned'):
            def clean_published():
                with Source(source_step, self.settings) as source:
                    source.remove(payload, state['manifest'])
                work['cleaned'] = True
                self.store.save(state)
            if not self._phase(state, work, 'cleanup', clean_published):
                return
        plan = state.get('adapter_request', {}) if work is not state.get('intake') else {}
        if plan and work.get('submission', {}).get('status') == 'accepted':
            # The service receipt can be durable even if the process stopped before
            # phase bookkeeping. Recover it without spending a retry or another POST.
            work['result'] = work['submission']['result']
        elif plan:
            def finalize():
                transport = adapter(step, self.settings)
                if not hasattr(transport, 'finalize'):
                    raise ValueError('Adapter no longer supports the accepted submission')
                progress = work.setdefault('submission', {})
                work['result'] = transport.finalize(plan, work.get('delivery_receipt', {}), progress,
                                                    lambda: self.store.save(state))
            if not self._phase(state, work, 'submission', finalize):
                return
        work.update(status='completed', completed_at=now())
        self.store.save(state)
        self._event(state, work, work['attempts'][-1], 'completed', 'submission' if plan else 'cleanup')

    def _execute(self, state):
        if state['status'] == 'completed':
            return state
        for work in self._work(state):
            if work.get('rescan_warning_pending'):
                attempt = work['attempts'][-1]
                if not self._event(state, work, attempt, 'waiting', 'transfer',
                                   'Changed source rescanned and accepted for retry', rescan=attempt['rescan']):
                    return state
                del work['rescan_warning_pending']
                self.store.save(state)
            if self._operator_stop(state, work):
                return state
            if state['status'] in ('paused', 'cancelled'):
                state['status'] = 'accepted'
            self._execute_work(state, work)
            if work['status'] != 'completed':
                if state['status'] in ('paused', 'cancelled'):
                    return state
                state['status'] = 'blocked'
                state['deliveries'][0]['status'] = 'blocked'
                self.store.save(state)
                return state
            if work is state['intake']:
                state['label'] = work['output_label']
        state['deliveries'][0]['status'] = 'completed'
        state.update(status='completed', completed_at=now())
        self.store.save(state)
        return state
