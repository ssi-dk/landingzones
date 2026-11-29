"""Runtime-local operator instructions shared by discovery, workers and monitoring."""
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path

from .execution.storage import atomic_json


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

    def change(self, scope, target, action):
        self.path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        descriptor = os.open(self.lock, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
        with os.fdopen(descriptor, 'r+') as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            state = self.read()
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
            atomic_json(self.path, state)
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
