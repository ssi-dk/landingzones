"""Route diagram and authenticated operator actions for the monitoring report."""
from collections import defaultdict
from datetime import datetime
from html import escape
import hmac
import os
import re
import stat
from urllib.parse import urlsplit

from .execution.storage import StateStore


def _route_label(path):
    endpoint = urlsplit(path)
    segments = (endpoint.path if endpoint.scheme else path).strip('/').split('/')
    short = '/'.join(segments[-2:]) or '/'
    return f'{endpoint.hostname} · {short}' if endpoint.hostname else short


def route_diagram(definitions, runs, scheduler, controls, local_runtime_ids=(), local_system=None):
    if not definitions:
        return ''
    statuses = {row['transfer_identifier']: row for row in (scheduler or {}).get('routes', [])}
    active = defaultdict(list)
    for run in runs:
        for attempt in run['activity']:
            if attempt['ended_at_utc'] is None and attempt['observation'] != 'stale':
                active[attempt['runtime_id'], attempt['system'], attempt['transfer_identifier']].append(
                    run['run_name'] or run['directory'] or run['run_id'])
    systems = defaultdict(list)
    for route in definitions:
        if route['source_path'] and route['destination_path']:
            systems[route['system'], route['runtime_id']].append(route)
    sections = []
    def owns(key):
        return key[1] in local_runtime_ids and (local_system is None or key[0] == local_system)

    selected_system = next((key for key in sorted(systems) if owns(key)), min(systems, default=None))
    for section, ((system, runtime), routes) in enumerate(sorted(systems.items())):
        nodes = sorted({route[key] for route in routes for key in ('source_path', 'destination_path')})
        incoming = {route['destination_path'] for route in routes}
        ranks = dict.fromkeys(set(nodes) - incoming, 0)
        # Longest reachable path through the queue layers. Bound cyclic routes to the same view.
        for _ in range(5):
            for route in routes:
                source = route['source_path']
                target = route['destination_path']
                if source in ranks and target not in ranks:
                    ranks[target] = min(ranks[source] + 1, 5)
        columns = defaultdict(list)
        for node in nodes:
            columns[ranks.get(node, 0)].append(node)
        height = min(500, max(155, max(map(len, columns.values())) * 23 + 30))
        width = 1150
        positions = {}
        for i, rank in enumerate(sorted(columns)):
            column = columns[rank]
            for j, node in enumerate(column):
                positions[node] = (100 + i * 935 / max(1, len(columns) - 1),
                                   18 + (j + .5) * (height - 36) / len(column))
        lines = []
        scanning = set()
        for route in routes:
            identifier = route['transfer_identifier']
            path = route['source_path']
            x1, y1 = positions[path]
            x2, y2 = positions[route['destination_path']]
            local = owns((system, runtime))
            report = statuses.get(identifier, {}) if local and scheduler and scheduler.get('runtime_id') == runtime else {}
            names = active[runtime, system, identifier]
            state = controls['routes'].get(route['flow_group']) if local else None
            if state:
                state = state.title()
            elif not route['enabled']:
                state = 'Disabled'
            elif names:
                state = 'Transferring'
            else:
                state = report.get('state_label', 'Configured')
            if state == 'Scanning':
                scanning.add(path)
            bend = (x1 + x2) / 2 if abs(x1 - x2) > 30 else x1 + 94
            tip = f"{identifier} · {state}\n{path} → {route['destination_path']}"
            if report:
                tip += f"\nLast scan: {report.get('last_scanned_at_utc') or '—'}"
                tip += f"\nNext scan: {report.get('next_due_at_utc') or '—'}"
            if names:
                tip += '\n' + ', '.join(names)
            selected = escape(route['flow_group'] or identifier)
            editable = ' data-route="' + selected + '"' if local and route['enabled'] else ''
            if abs(x1 - x2) > 190:
                direction = 1 if x2 > x1 else -1
                x1 += direction * 89
                x2 -= direction * 89
            lines.append(
                f'<g class="route-link {escape(state.lower())}"{editable}><title>{escape(tip)}</title>'
                f'<path marker-end="url(#route-end-{section})" d="M{x1:.1f},{y1:.1f} C{bend:.1f},{y1:.1f} {bend:.1f},{y2:.1f} {x2:.1f},{y2:.1f}"/>'
                f'<circle cx="{bend:.1f}" cy="{(y1+y2)/2:.1f}" r="3"/></g>')
        for path, (x, y) in positions.items():
            label = _route_label(path)
            related = [route['flow_group'] or route['transfer_identifier'] for route in routes
                       if route['source_path'] == path and route['enabled']]
            group = ' data-routes="' + escape(','.join(related)) + '"' if related and owns((system, runtime)) else ''
            kind = 'scanning' if path in scanning else ''
            lines.append(
                f'<g class="folder-node {kind}" transform="translate({x:.1f} {y:.1f})"{group}>'
                f'<title>{escape(path)}{" · Scanning" if kind else ""}</title>'
                '<rect x="-89" y="-8" width="178" height="16" rx="4"/>'
                f'<text text-anchor="middle" y="3">{escape(label if len(label) <= 28 else "…" + label[-27:])}</text></g>')
        opened = ' open' if (system, runtime) == selected_system else ''
        sections.append(
            f'<details class="route-system" name="system-routes"{opened}><summary>{escape(system)} <small>{escape(runtime)}</small></summary>'
            f'<svg role="img" aria-label="Route and folder diagram for {escape(system)}" viewBox="0 0 {width} {height}">'
            f'<defs><marker id="route-end-{section}" orient="auto" markerWidth="5" markerHeight="5" refX="4" refY="2.5">'
            '<path d="M0,0 L5,2.5 L0,5 Z" fill="#869f98"/></marker></defs>'
            + ''.join(lines) + '</svg></details>')
    return ('<section id="routes"><h2>Route map</h2><p class="muted">'
            'Teal shows active transfers. Amber shows discovery. Hover over a folder or route for details.</p>'
            + ''.join(sections) + '</section>') if sections else ''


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
        'requests': ('pause', 'cancel', 'resume'),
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
    requests: ['pause', 'cancel', 'resume'],
    acknowledged: ['acknowledge', 'unacknowledge'],
    watches: ['watch', 'unwatch']
  };
  function selectScope() {
    command.replaceChildren(...actions[scope.value].map(action => new Option(action, action)));
    form.querySelectorAll('[data-scope]').forEach(section => {
      section.hidden = section.dataset.scope !== scope.value;
    });
  }
  scope.addEventListener('change', selectScope);
  selectScope();
  document.querySelectorAll('[data-route], [data-routes]').forEach(node => {
    const select = () => {
      const routes = (node.dataset.route || node.dataset.routes).split(',');
      const match = routes.find(route => [...form.elements.routes.options].some(option => option.value === route));
      if (!match) return;
      scope.value = 'routes';
      selectScope();
      form.elements.routes.value = match;
      form.elements.routes.focus();
      if (routes.length > 1) output.textContent = 'This folder has multiple outbound routes. Select the intended route.';
    };
    node.setAttribute('tabindex', '0');
    node.setAttribute('role', 'button');
    node.addEventListener('click', select);
    node.addEventListener('keydown', event => {
      if (event.key === 'Enter' || event.key === ' ') {
        event.preventDefault();
        select();
      }
    });
  });
  document.querySelectorAll('[data-watch], [data-issue]').forEach(button => {
    button.addEventListener('click', () => {
      scope.value = button.dataset.watch ? 'watches' : 'acknowledged';
      selectScope();
      form.elements[scope.value].value = button.dataset.watch || button.dataset.issue;
      form.scrollIntoView({block: 'center'});
      document.getElementById('operator-token').focus({preventScroll: true});
    });
  });
  form.addEventListener('submit', async event => {
    event.preventDefault();
    const target = scope.value === 'runtime' ? '' : form.elements[scope.value].value;
    if (command.value === 'cancel' && !confirm('Cancel at the next safe boundary?')) return;
    try {
      const response = await fetch('/api/admin', {
        method: 'POST',
        headers: {'Content-Type': 'application/json', Authorization: 'Bearer ' + document.getElementById('operator-token').value},
        body: JSON.stringify({scope: scope.value, target, action: command.value})
      });
      const result = await response.json();
      output.textContent = response.ok ? 'Saved. Refresh to update the report.' : result.error;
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
