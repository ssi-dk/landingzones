"""Run an opt-in, single-file reachability check under the owning route lock."""

from contextlib import ExitStack
from datetime import datetime, timezone
import errno
import hashlib
import json
import os
from pathlib import Path
import shutil
import stat
import subprocess
from tempfile import TemporaryDirectory
import time
import uuid
import warnings

from landingzones.transfer_events import append_transfer_event, create_transfer_event, new_identifier
from .adapters import adapter
from .model import local_root
from .source import Source
from .storage import atomic_json


FILE_NAME = 'heartbeat.txt'


class ProbeLocation:
    """A private probe directory within a configured queue."""

    def __init__(self, queue, transport, token):
        if str(uuid.UUID(token)) != token:
            raise ValueError('Invalid heartbeat identity')
        self.name = '.landingzones-heartbeat-' + token
        self.transport = transport
        self.path = transport.path(self.name) if transport else Path(local_root(queue)) / self.name
        self.file = f'{self.path}/{FILE_NAME}'

    def create(self):
        if self.transport:
            self.transport.check_path(self.transport.root)
            self.transport.sftp.mkdir(self.path, mode=0o700)
        else:
            self.path.mkdir(mode=0o700)
        self._check_directory()

    def _check_directory(self):
        if self.transport:
            mode = self.transport.check_path(self.path).st_mode
        else:
            local_root(str(self.path))
            info = self.path.lstat()
            if info.st_uid != os.geteuid():
                raise PermissionError('Heartbeat directory owner differs from executor')
            mode = info.st_mode
        if not stat.S_ISDIR(mode) or mode & 0o077:
            raise PermissionError('Heartbeat requires a private directory')

    def write(self, payload):
        if self.transport:
            with self.transport.sftp.open(self.file, 'x+b') as stream:
                stream.write(payload)
        else:
            with open(self.file, 'xb') as stream:
                stream.write(payload)

    def read(self, size):
        if self.transport:
            info = self.transport.check_path(self.file)
            open_file = self.transport.sftp.open
        else:
            info = Path(self.file).lstat()
            open_file = open
        if not stat.S_ISREG(info.st_mode):
            raise ValueError('Heartbeat result is not a regular file')
        with open_file(self.file, 'rb') as stream:
            return stream.read(size + 1)

    def cleanup(self):
        try:
            self._check_directory()
        except OSError as exc:
            if exc.errno == errno.ENOENT:
                return
            raise
        if self.transport:
            if self.transport.exists(f'{self.name}/{FILE_NAME}'):
                if not stat.S_ISREG(self.transport.check_path(self.file).st_mode):
                    raise ValueError('Unexpected entry in heartbeat directory')
                self.transport.sftp.remove(self.file)
            self.transport.sftp.rmdir(self.path)
        else:
            file = Path(self.file)
            try:
                if not stat.S_ISREG(file.lstat().st_mode):
                    raise ValueError('Unexpected entry in heartbeat directory')
            except FileNotFoundError:
                pass
            else:
                file.unlink()
            self.path.rmdir()


def _transfer(step, left, right, payload, lock):
    accepted = {FILE_NAME: {'kind': 'file', 'size': len(payload), 'sha256': hashlib.sha256(payload).hexdigest()}}
    if step.rsync_source_pull:
        remote = left.transport.remote_directory(left.name, literal_source=True)
        with TemporaryDirectory(prefix='landingzones-heartbeat-') as scratch:
            left.transport.copy_manifest(remote, str(right.path) + '/', scratch, accepted, lock)
    elif step.adapter == 'rsync' and right.transport:
        remote = right.transport.remote_directory(right.name)
        right.transport.copy_manifest(str(left.path) + '/', remote, right.path, accepted, lock)
    elif step.adapter == 'rsync' and not left.transport and not right.transport:
        subprocess.run(['rsync', '--', left.file, right.file], check=True, capture_output=True, timeout=60,
                       pass_fds=lock.pass_fds)
    elif left.transport and right.transport:
        with TemporaryDirectory(prefix='landingzones-heartbeat-') as scratch:
            local = str(Path(scratch) / FILE_NAME)
            left.transport.sftp.get(left.file, local)
            right.transport.sftp.put(local, right.file, confirm=True)
    elif left.transport:
        left.transport.sftp.get(left.file, right.file)
    elif right.transport:
        right.transport.sftp.put(left.file, right.file, confirm=True)
    else:
        shutil.copyfile(left.file, right.file)


def _run_probe(step, settings, token, lock, recover):
    payload = f'Landing Zones heartbeat {token}\n'.encode()
    phase = 'Open endpoints'
    try:
        with ExitStack() as stack:
            source = stack.enter_context(Source(step, settings))
            target = stack.enter_context(adapter(step, settings))
            left = ProbeLocation(step.source, source.transport, token)
            right = ProbeLocation(step.destination, target if '://' in step.destination else None, token)
            if step.source == step.destination:
                raise ValueError('Heartbeat endpoints must differ')
            # A previously interrupted check may have left one private directory.
            if recover:
                phase = 'Clean up previous probe'
                with ExitStack() as recovery:
                    recovery.callback(left.cleanup)
                    recovery.callback(right.cleanup)
            with ExitStack() as cleanup:
                phase = 'Create source probe'
                left.create()
                cleanup.callback(left.cleanup)
                left.write(payload)
                phase = 'Create destination probe'
                right.create()
                cleanup.callback(right.cleanup)
                phase = 'Transfer probe'
                _transfer(step, left, right, payload, lock)
                phase = 'Verify destination bytes'
                if right.read(len(payload)) != payload:
                    raise ValueError('Heartbeat payload differs')
                phase = 'Remove probe'
    except Exception as exc:
        return f'{phase} · {type(exc).__name__}'
    return ''


def _report(step, settings, state, path):
    result = state['unreported']
    event = create_transfer_event(
        step.identifiers, step.system, step.runtime_id, step.users,
        'failed' if result['detail'] else 'completed', 'transfer',
        event_id=result['event_id'], event_time_utc=result['checked_at_utc'],
        run_id=result['event_id'], attempt_id=result['event_id'],
        flow_group=step.flow_group, source_path=step.source, destination_path=step.destination,
        message=json.dumps({
            'kind': 'route_heartbeat', 'interval_seconds': result['interval_seconds'],
            'detail': result['detail'],
        }),
    )
    append_transfer_event(settings['event_spool'], event, durable=True)
    del state['unreported']
    atomic_json(path, state)


def check_due_heartbeat(step, settings, lock, interval):
    # Endpoint changes select a fresh state file. Recovery never cleans a new queue.
    key = json.dumps([step.runtime_id, step.system, step.flow_group, step.source, step.destination])
    state_path = Path(settings['state_dir']) / 'heartbeats' / (hashlib.sha256(key.encode()).hexdigest() + '.json')
    try:
        try:
            state = json.loads(state_path.read_text())
        except FileNotFoundError:
            state = {}
        if 'unreported' in state:
            _report(step, settings, state, state_path)
        current = time.time()
        if 0 <= current - state.get('started_at', 0) < interval:
            return
        previous_probe = state.get('probe')
        token = previous_probe or new_identifier()
        state = {'started_at': current, 'probe': token}
        atomic_json(state_path, state)
        detail = _run_probe(step, settings, token, lock, bool(previous_probe))
        if not detail:
            del state['probe']
        state['unreported'] = {
            'event_id': new_identifier(), 'checked_at_utc': datetime.now(timezone.utc).isoformat(
                timespec='microseconds').replace('+00:00', 'Z'),
            'interval_seconds': interval, 'detail': detail,
        }
        atomic_json(state_path, state)
        _report(step, settings, state, state_path)
    except (OSError, ValueError) as exc:
        warnings.warn('Could not record route heartbeat: ' + type(exc).__name__)
