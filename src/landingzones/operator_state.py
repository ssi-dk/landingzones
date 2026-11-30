"""Runtime-local operator instructions shared by discovery, workers and monitoring."""
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
from contextlib import contextmanager

from .execution.storage import atomic_json

SOURCE_CHANGED = ('Source changed since acceptance', 'Source changed during transfer')


def rescan_attempt(state):
    """Return the failed attempt that can safely be rescanned before custody changes."""
    if state['status'] != 'blocked' or state.get('intake') or state.get('adapter_request'):
        return None
    work = state['deliveries'][0]['steps'][0]
    attempts = work['attempts']
    if work['status'] != 'parked' or not attempts or any(work.get(key) for key in (
        'staged', 'cleanup_intent', 'promotion_intent', 'cleaned', 'published', 'verified',
    )) or any(item['phase'] != 'transfer' for item in attempts):
        return None
    latest = attempts[-1]
    if latest['status'] == 'failed' and latest.get('error') in SOURCE_CHANGED:
        return latest
    return None


class OperatorState:
    def __init__(self, state_dir):
        root = Path(state_dir) / 'operator'
        self.path = root / 'controls.json'
        self.lock = root / 'controls.lock'

    def read(self):
        try:
            with self.path.open() as stream:
                return json.load(stream)
        except FileNotFoundError:
            return {'runtime': '', 'routes': {}, 'requests': {}, 'acknowledged': {}, 'watches': {}}

    @contextmanager
    def _locked(self):
        self.path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        descriptor = os.open(self.lock, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
        with os.fdopen(descriptor, 'r+') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            state = self.read()
            yield state
            atomic_json(self.path, state)

    def queue_rescan(self, target, attempt_id):
        with self._locked() as state:
            state.setdefault('rescans', {})[target] = {'attempt_id': attempt_id}
        return state

    def finish_rescan(self, target, attempt_id, error=None):
        with self._locked() as state:
            pending = state.get('rescans', {}).get(target, {})
            if pending.get('attempt_id') == attempt_id:
                if error is None:
                    del state['rescans'][target]
                else:
                    pending['error'] = error

    def change(self, scope, target, action):
        with self._locked() as state:
            if scope == 'runtime':
                state[scope] = '' if action == 'resume' else action
            elif action in ('resume', 'unwatch', 'unacknowledge'):
                state[scope].pop(target, None)
            elif action in ('watch', 'acknowledge'):
                state[scope].setdefault(target, datetime.now(timezone.utc).isoformat())
            else:
                state[scope][target] = action
                if scope == 'routes' and action == 'cancel':
                    for receipt in self.path.parent.parent.glob('*.json'):
                        with receipt.open() as stream:
                            request = json.load(stream)
                        delivery = request.get('deliveries') or []
                        if (delivery and delivery[0]['flow_group'] == target
                                and request['status'] != 'completed'):
                            state['requests'][request['request_id']] = 'cancel'
        return state

    def admission(self, route):
        state = self.read()
        return state['runtime'] or state['routes'].get(route, '')

    def request(self, route, request_id):
        state = self.read()
        modes = {state['runtime'], state['routes'].get(route), state['requests'].get(request_id)}
        if 'cancel' in modes:
            return 'cancel'
        if 'pause' in modes:
            return 'pause'
        return ''


class TransferInterrupted(Exception):
    """An operator paused or cancelled transfer work before custody changed."""
