"""Authenticated operator actions for the monitoring report."""
from datetime import datetime
from html import escape
import hmac
import os
import re
import stat

from .execution.storage import StateStore
from .operator_state import rescan_attempt


def matching_notifications(runs, watches):
    if not watches:
        return []
    results = []
    for run in runs:
        stamp = run['completed_at_utc']
        if run['state'] != 'completed' or not run['run_id'] or not stamp:
            continue
        selectors = ['run:' + run['run_id'], 'run:' + (run['run_name'] or run['directory'] or ''),
                     *('tag:' + tag for tag in run['tags'])]
        ended = datetime.fromisoformat(stamp.replace('Z', '+00:00'))
        if any(key in watches and ended >= datetime.fromisoformat(watches[key]) for key in selectors):
            results.append((stamp, run['run_id'], run['run_name'] or run['directory'] or run['run_id']))
    return sorted(results, reverse=True)


def admin_token(path):
    if not path:
        return None
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        return None
    with os.fdopen(fd, 'rb') as file:
        info = os.fstat(file.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_mode & 0o077 or info.st_uid != os.geteuid():
            raise ValueError('Monitoring admin token file must be private and owned by the service account')
        token = file.read(513).strip()
    if not re.fullmatch(rb'[A-Za-z0-9_-]{32,128}', token):
        raise ValueError('Monitoring admin token must contain 32–128 URL-safe characters')
    return token


def auth_matches(token, authorization):
    return token is not None and authorization.startswith('Bearer ') and hmac.compare_digest(
        token, authorization[7:].encode('utf-8'))


def apply_action(operator, routes, scopes, payload):
    if not isinstance(payload, dict) or set(payload) != {'scope', 'target', 'action'}:
        raise ValueError('Expected a scope, target and action')
    scope, target, action = (payload[key] for key in ('scope', 'target', 'action'))
    if not all(isinstance(value, str) for value in (scope, target, action)):
        raise ValueError('Invalid scope, target or action')
    allowed = {
        'runtime': ('drain', 'pause', 'resume'),
        'routes': ('drain', 'pause', 'cancel', 'resume'),
        'requests': ('pause', 'cancel', 'resume', 'rescan'),
        'acknowledged': ('acknowledge', 'unacknowledge'),
        'watches': ('watch', 'unwatch'),
    }
    if action not in allowed.get(scope, ()):
        raise ValueError('Unsupported action for this target')
    if scope == 'runtime':
        if target:
            raise ValueError('Runtime actions do not take an identifier')
    elif scope == 'routes':
        if target not in routes:
            raise ValueError('Select a configured route for this runtime')
    elif scope == 'requests':
        if not re.fullmatch(r'[a-f0-9]{64}', target):
            raise ValueError('Expected a native transfer request ID')
        request = StateStore(operator.path.parent.parent).read(target)
        if request['deliveries'][0]['flow_group'] not in routes or request.get('status') == 'completed':
            raise ValueError('Request is complete or does not belong to this runtime')
        if action == 'rescan':
            attempt = rescan_attempt(request)
            if not attempt:
                raise ValueError('Rescan requires a parked source-change failure before cleanup or publication')
            return operator.queue_rescan(target, attempt['attempt_id'])
    elif scope == 'acknowledged':
        if target not in scopes and target not in operator.read()['acknowledged']:
            raise ValueError('Issue is no longer reported')
    elif not re.fullmatch(r'(run|tag):[A-Za-z0-9][A-Za-z0-9_.-]{0,127}', target):
        raise ValueError('Choose a run identifier, folder name or tag')
    return operator.change(scope, target, action)


def admin_controls(routes, runs, issues, controls, local_system=None):
    options = ''.join(
        f'<option value="{escape(route)}">{escape(route)} · {escape(controls["routes"].get(route, "available"))}</option>'
        for route in sorted(routes))
    requests = {
        attempt['request_id']: f"{run['run_name'] or run['directory']} · {attempt['transfer_identifier']}"
        for run in runs if run['state'] != 'completed'
        for attempt in run['activity']
        if attempt['request_id'] and (attempt.get('flow_group') or attempt['transfer_identifier']) in routes
        and (local_system is None or attempt['system'] == local_system)
    }
    request_options = ''.join(f'<option value="{escape(key)}">{escape(label)}</option>'
                              for key, label in sorted(requests.items(), key=lambda item: item[1]))
    issue_options = ''.join(f'<option value="{escape(key)}">{escape(label)}</option>' for key, label in issues.items())
    watch_labels = ', '.join(sorted(controls['watches']))
    return f"""
<section id="operator"><h2>Operator controls</h2>
<form id="operator-form" class="toolbar" method="post" action="/api/admin">
<label>Admin token <input id="operator-token" type="password" autocomplete="off" required></label>
<label>Target <select name="scope">
<option value="runtime">Runtime</option><option value="routes">Route</option>
<option value="requests">Transfer request</option><option value="acknowledged">Issue</option>
<option value="watches">Run or tag</option></select></label>
<label data-scope="routes" hidden>Route <select name="routes">{options}</select></label>
<label data-scope="requests" hidden>Run <select name="requests">{request_options}</select></label>
<label data-scope="acknowledged" hidden>Issue <select name="acknowledged">{issue_options}</select></label>
<label data-scope="watches" hidden>Selector <input name="watches" placeholder="run:folder-name or tag:tag-name"></label>
<label>Action <select name="action"></select></label>
<button type="submit">Apply</button><output aria-live="polite"></output>
</form>
<p class="muted">Runtime state: {escape(controls['runtime'] or 'accepting transfers')}.
Drain finishes admitted work and holds new requests. Pause and cancel take effect at a safe transfer boundary.</p>
<p class="muted">Completion watches: <span id="watch-labels">{escape(watch_labels or 'none')}</span></p>
</section>{ADMIN_SCRIPT}"""


ADMIN_SCRIPT = """
<script>
document.addEventListener('DOMContentLoaded', () => {
  const form = document.getElementById('operator-form');
  const command = form.elements.action;
  const scope = form.elements.scope;
  const output = form.querySelector('output');
  const actions = {
    runtime: ['drain', 'pause', 'resume'],
    routes: ['drain', 'pause', 'cancel', 'resume'],
    requests: ['pause', 'cancel', 'resume', 'rescan'],
    acknowledged: ['acknowledge', 'unacknowledge'],
    watches: ['watch', 'unwatch']
  };
  function selectScope() {
    command.replaceChildren(...actions[scope.value].map(action =>
      new Option(action === 'rescan' ? 'Rescan and retry' : action, action)));
    form.querySelectorAll('[data-scope]').forEach(section => {
      section.hidden = section.dataset.scope !== scope.value;
    });
  }
  scope.addEventListener('change', selectScope);
  selectScope();
  document.addEventListener('click', event => {
    const button = event.target.closest('[data-control-scope], [data-watch], [data-issue]');
    if (!button) return;
    const targetScope = button.dataset.controlScope || (button.dataset.watch ? 'watches' : 'acknowledged');
    const target = button.dataset.controlTarget || button.dataset.watch || button.dataset.issue;
    const field = form.elements[targetScope];
    if (field instanceof HTMLSelectElement && ![...field.options].some(option => option.value === target)) return;
    scope.value = targetScope;
    selectScope();
    field.value = target;
    if (button.dataset.controlAction) command.value = button.dataset.controlAction;
    output.textContent = '';
    form.scrollIntoView({block: 'center'});
    const token = document.getElementById('operator-token');
    (token.value ? command : token).focus({preventScroll: true});
  });
  form.addEventListener('submit', async event => {
    event.preventDefault();
    const target = scope.value === 'runtime' ? '' : form.elements[scope.value].value;
    if (command.value === 'cancel' && !confirm('Cancel at the next safe boundary?')) return;
    if (command.value === 'rescan' && !confirm('Rescan this folder and transfer its current contents?')) return;
    try {
      const response = await fetch('/api/admin', {
        method: 'POST',
        headers: {'Content-Type': 'application/json', Authorization: 'Bearer ' + document.getElementById('operator-token').value},
        body: JSON.stringify({scope: scope.value, target, action: command.value})
      });
      const result = await response.json();
      output.textContent = response.ok ? (command.value === 'rescan'
        ? 'Rescan queued for the next discovery cycle.' : 'Saved. Refresh to update the report.') : result.error;
      if (response.ok && scope.value === 'watches') {
        document.getElementById('watch-labels').textContent = Object.keys(result.watches).sort().join(', ') || 'none';
      }
    } catch {
      output.textContent = 'The administration request could not be saved.';
    }
  });
});
</script>
"""


NOTIFICATION_SCRIPT = """
<script>
(() => {
  if (!('Notification' in window)) return;
  const button = document.getElementById('desktop-notifications');
  function showNewCompletions() {
    try {
      const remembered = new Set(JSON.parse(localStorage.getItem('landingzones-completions') || '[]'));
      const current = [...document.querySelectorAll('[data-completion]')].map(item => item.dataset.completion);
      const unseen = current.filter(key => !remembered.has(key));
      if (unseen.length) {
        const body = unseen.length === 1 ? 'A watched transfer completed.' : `${unseen.length} watched transfers completed.`;
        const notification = new Notification('Landing Zones', {body});
        notification.onclick = () => window.focus();
        localStorage.setItem('landingzones-completions', JSON.stringify([...remembered, ...unseen].slice(-250)));
      }
    } catch { /* The dashboard feed remains available if this browser disallows notifications. */ }
  }
  if (Notification.permission === 'granted') {
    showNewCompletions();
  } else if (Notification.permission === 'default') {
    button.hidden = false;
    button.addEventListener('click', async () => {
      button.hidden = true;
      if (await Notification.requestPermission() === 'granted') showNewCompletions();
    });
  }
})();
</script>
"""
