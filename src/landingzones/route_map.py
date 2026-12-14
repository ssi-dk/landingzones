"""Render the report topology and active Transfer Run journeys."""

from collections import defaultdict
from datetime import datetime, timedelta
from fnmatch import fnmatchcase
from html import escape
import posixpath
import re
from urllib.parse import quote, unquote, urlsplit

from .monitoring import _route_key
from .scheduler_status import route_history
from .route_map_style import MAP_SCRIPT


ICONS = {
    'sequencer': '<rect x="3" y="2.5" width="10" height="11" rx="2"/><path d="M5.5 5h5m-5 2.5h3m-3 3h.1"/>',
    'server': '<rect x="2" y="2.5" width="12" height="4.5" rx="1"/><rect x="2" y="9" width="12" height="4.5" rx="1"/><path d="M5 4.75h.1M5 11.25h.1"/>',
    'folder': '<path d="M2 4.5a1 1 0 0 1 1-1h3.5l1.5 1.75h5a1 1 0 0 1 1 1v5a1 1 0 0 1-1 1H3a1 1 0 0 1-1-1z"/>',
}


def _icon(kind):
    return ('<svg class="map-icon" viewBox="0 0 16 16" fill="none" stroke="currentColor"'
            ' stroke-width="1.35" stroke-linejoin="round" stroke-linecap="round" aria-hidden="true">'
            + ICONS[kind] + '</svg>')


def _endpoint(path, system, aliases):
    legacy = re.fullmatch(r'((?:[\w.-]+@)?[\w.-]+):(/.*)', path) if '://' not in path else None
    try:
        remote = urlsplit('ssh://' + legacy[1] + legacy[2] if legacy else path)
        host = remote.hostname
        port = remote.port
    except ValueError:
        host = None
    if host:
        address = unquote(remote.path).removesuffix('/*')
        host_alias = host.casefold().rstrip('.')
        address_alias = f'[{host_alias}]' if ':' in host_alias else host_alias
        endpoint_alias = f'{address_alias}:{port}'
        matched_alias = endpoint_alias if port is not None and endpoint_alias in aliases else host_alias
        identity = aliases.get(matched_alias)
        # Keep distinct remote accounts/ports separate unless the deployment names
        # the host explicitly. Always keep each configured path distinct.
        if identity is None:
            return host, remote.netloc, posixpath.normpath(address)
        return identity[0], matched_alias if identity[1] == 'sequencer' else '', posixpath.normpath(address)
    identity = aliases.get(system.casefold().rstrip('.'))
    return identity[0] if identity else system, '', posixpath.normpath(path.removesuffix('/*'))


def _host_aliases(hosts):
    return {alias.casefold().rstrip('.'): (host['label'], host['kind'])
            for host in hosts for alias in host['aliases']}


def detail_journey(hops, hosts):
    """Draw observed connections in order, keeping local hops inside their system node."""
    aliases = _host_aliases(hosts)
    kinds = {host['label']: host['kind'] for host in hosts}
    chains = []
    for hop in hops:
        event, label = hop['event'], hop['label']
        source = (_endpoint(event['source_path'], event['system'], aliases)[0]
                  if event['source_path'] else 'Unknown source')
        destination = (_endpoint(event['destination_path'], event['system'], aliases)
                       if event['destination_path'] else ('Unknown destination', '', ''))
        target = destination[0]
        phase = {'promotion': 'Publication', 'cleanup': 'Source cleanup'}.get(
            event['phase'], event['phase'].capitalize())
        current = ' aria-current="step"' if hop['latest'] else ''
        details = f'{source} → {target} · {event["transfer_identifier"]} · {label} · {phase}'
        caption = posixpath.basename(destination[2]) if source == target else phase
        link = (f'<a class="detail-hop {hop["state"]}" href="#{hop["row_id"]}"{current} '
                f'aria-label="{escape(details)}" title="{escape(details)}">'
                f'<strong>{escape(label)}</strong><small>{escape(caption or phase)}</small></a>')
        if not chains or chains[-1][-1][0] != source:
            chains.append([(source, [])])
        chain = chains[-1]
        if source == target:
            chain[-1][1].append(link)
        else:
            chain.append((None, [link]))
            chain.append((target, []))

    if not chains:
        return ''
    diagrams = []
    for chain in chains:
        items = []
        for system, links in chain:
            if system is None:
                items.append('<li class="detail-edge">' + links[0] + '</li>')
                continue
            items.append(
                f'<li class="detail-node"><span class="detail-system">{_icon(kinds.get(system, "server"))}'
                f'<strong>{escape(system)}</strong></span>' + ''.join(links) + '</li>'
            )
        diagrams.append('<ol class="detail-chain" aria-label="Observed transfer hops">' + ''.join(items) + '</ol>')
    return ('<section aria-labelledby="run-journey-title"><h2 id="run-journey-title">Run journey</h2>'
            '<div class="detail-journey">' + ''.join(diagrams) + '</div></section>')


def _run_name(run):
    return run['run_name'] or run['directory'] or run['run_id']


def _run_link(run, label=None):
    return f'<a href="/runs/{quote(run["run_id"], safe="")}">{escape(label or _run_name(run))}</a>'


def _tags(tags, admin=False):
    return ''.join(
        f'<button class="map-tag" type="button" data-watch="tag:{escape(tag)}" '
        f'title="Watch completions tagged {escape(tag)}">{escape(tag)}</button>'
        if admin else f'<span class="map-tag">{escape(tag)}</span>' for tag in tags
    )


def _timestamp(stamp):
    return f'<time datetime="{escape(stamp)}">{escape(stamp[:10])} {escape(stamp[11:19])}</time>'


def _route_history(entries):
    if not entries:
        return '<p class="map-note">No arrivals in this view.</p>'
    return '<ul class="map-arrivals">' + ''.join(
        f'<li>{_run_link(run)} {_timestamp(stamp)}</li>' for stamp, run in entries
    ) + '</ul>'


def _fields(rows):
    return '<dl class="map-fields">' + ''.join(
        f'<div><dt>{label}</dt><dd>{escape(str(value))}</dd></div>'
        for label, value in rows if value is not None
    ) + '</dl>'


def _action(scope, target, label):
    return (f'<button class="map-action" type="button" data-control-scope="{scope}" '
            f'data-control-target="{escape(target)}">{label}</button>')


def _inspect_button(label, details, content, classes, attrs=''):
    return (
        f'<button type="button" class="map-select {classes}" aria-expanded="false" '
        f'aria-controls="map-inspector" aria-label="{escape(label)}"{attrs}>{content}</button>'
        f'<template><h3>{escape(label)}</h3>{details}</template>'
    )


def _short_folder(endpoint):
    parts = endpoint[2].strip('/').split('/')
    path = '/'.join(parts[-3:]) or '/'
    return '…/' + path if len(parts) > 3 else path


def _node(label, kind, index, history):
    content = _icon(kind) + f'<span>{escape(label)}</span>'
    detail = '<h4>Recent arrivals <small>UTC</small></h4>' + _route_history(history)
    return _inspect_button(label, detail, content, 'map-node', f' data-node-id="{index}" title="{escape(label)}"')


def _route_entry(route, index, pair, nodes, column, state, report, arrivals, editable):
    identifier = route['transfer_identifier']
    source, destination = pair
    fields = [('State', state), ('Execution system', route['system']), ('Runtime', route['runtime_id']),
              ('Source', route['source_path']), ('Destination', route['destination_path'])]
    if report:
        fields.extend([('Discovery', report['state_label']), ('Last scan (UTC)', report['last_scanned_at_utc']),
                       ('Last successful check (UTC)', report.get('last_success_at_utc')),
                       ('Last completed transfer (UTC)', report.get('last_transfer_at_utc')),
                       ('Failing since (UTC)', report.get('failed_since_utc')),
                       ('Next scan (UTC)', report['next_due_at_utc'])])
    detail = (_fields(fields) + '<h4>Recent arrivals at destination <small>UTC</small></h4>'
              + _route_history(arrivals))
    if editable:
        detail += '<div class="map-actions">' + _action('routes', route['flow_group'] or identifier, 'Manage route') + '</div>'
    location = f'{source[0]} → {destination[0]}'
    search = ' '.join((identifier, route['flow_group'] or '', route['system'], source[0], destination[0],
                       route['source_path'], route['destination_path']))
    attrs = (f' data-route-id="{index}" data-source="{nodes[source[0]]}" data-target="{nodes[destination[0]]}"'
             f' data-route-step="{column}"'
             f' aria-description="{escape(location)} · {escape(state)}"')
    content = (f'<span class="map-route-name">{escape(identifier)}</span>'
               f'<small>{escape(location)} · {escape(state)}</small>')
    path = (f'<template class="map-path"><span title="{escape(route["source_path"])}">'
            f'<strong>{escape(source[0])}</strong> {escape(_short_folder(source))}</span>'
            f'<span aria-hidden="true">→</span><span title="{escape(route["destination_path"])}">'
            f'<strong>{escape(destination[0])}</strong> {escape(_short_folder(destination))}</span></template>')
    return (f'<li class="map-route" data-route-search="{escape(search)}">'
            + _inspect_button(identifier, detail, content, 'map-route-button', attrs) + path + '</li>')


def _active(attempt):
    return attempt['ended_at_utc'] is None and attempt['observation'] != 'stale'


def _configured_successors(routes, endpoints):
    sources = defaultdict(list)
    for key, pair in endpoints.items():
        sources[key[0], pair[0]].append(key)
    return {
        key: [candidate for candidate in sources[key[0], pair[1]] if candidate != key]
        for key, pair in endpoints.items() if not routes[key]['is_end_point']
    }


def _stage_endpoints(stage, endpoints, aliases):
    if stage['source_path'] and stage['destination_path']:
        return (_endpoint(stage['source_path'], stage['system'], aliases),
                _endpoint(stage['destination_path'], stage['system'], aliases))
    return endpoints.get(_route_key(stage))


def _run_journey(run, endpoints, successors, aliases):
    attempts = defaultdict(list)
    for attempt in run['activity']:
        attempts[_route_key(attempt)].append(attempt)
    steps = []
    visited = set()
    for stage in run.get('observed_stages', ()):
        key = _route_key(stage)
        visited.add(key)
        pair = _stage_endpoints(stage, endpoints, aliases)
        live = [attempt for attempt in attempts[key] if _active(attempt)]
        if live:
            status = 'active'
            label = ' · '.join(dict.fromkeys(_phase(attempt['phase']) for attempt in live))
        else:
            status = 'completed' if stage['status'] == 'completed' else 'observed'
            label = {'started': 'Last reported', 'completed': 'Completed', 'delivered': 'Delivered',
                     'waiting': 'Waiting', 'failed': 'Failed'}.get(stage['status'], stage['status'].title())
            if stage['status'] == 'started' and any(attempt['observation'] == 'stale' for attempt in attempts[key]):
                label = 'Stale observation'
        steps.append((key, pair, status, label, live))

    # Only a unique queue match identifies a next stage. An observed stage
    # already carries its own route identity even if the configured queue changed.
    possible = []
    if steps:
        key, pair, *_ = steps[-1]
        while pair == endpoints.get(key):
            possible = [candidate for candidate in successors.get(key, ()) if candidate not in visited]
            if len(possible) != 1:
                break
            key, = possible
            visited.add(key)
            pair = endpoints[key]
            steps.append((key, pair, 'upcoming', 'Awaiting observation', []))
    return steps, possible


def _phase(value):
    return {'transfer': 'Transferring', 'promotion': 'Publication', 'cleanup': 'Source cleanup'}.get(
        value, value.replace('_', ' ').title())


def _stage_html(key, pair, status, label, live):
    path = (f'{pair[0][0]} → {pair[1][0]}' if pair else key[1])
    destination = f' · {_short_folder(pair[1])}' if pair else ''
    progress = ''
    if len(live) == 1:
        sample = live[0].get('progress') or {}
        done, total = sample.get('bytes_done'), sample.get('bytes_total')
        if done is not None and total:
            percent = min(100, max(0, done * 100 / total))
            progress = (f'<progress aria-label="{percent:.1f}% transferred" '
                        f'value="{percent:.2f}" max="100"></progress>')
    return (f'<li class="journey-stage {status}"><span class="stage-status">{escape(label)}</span>'
            f'<strong>{escape(path)}</strong><small>{escape(key[2] + destination)}</small>{progress}</li>')


def _route_group(identifier, groups):
    return next((label for label, patterns in groups.items()
                 if any(fnmatchcase(identifier.casefold(), pattern.casefold()) for pattern in patterns)), '')


def _run_group_context(run, groups):
    members = {}
    for stage in run.get('observed_stages', ()):
        identifier = stage['transfer_identifier']
        if identifier != run['transfer_identifier'] and (label := _route_group(identifier, groups)):
            members.setdefault(label, identifier)
    return ''.join(f'<small class="run-route-group">{escape(label)} · {escape(identifier)}</small>'
                   for label, identifier in members.items())


def _step(pair):
    return (pair[0][0], pair[1][0]) if pair else None


def _active_transfers(runs, endpoints, successors, aliases, steps, routes, admin, editable,
                      activity_table, payload_cell):
    columns = defaultdict(list)
    for run in runs:
        current = defaultdict(list)
        for attempt in run['activity']:
            if _active(attempt):
                current[_route_key(attempt)].append(attempt)
        if not current:
            continue

        journey, possible = _run_journey(run, endpoints, successors, aliases)
        observed = {key: pair for key, pair, status, _, _ in journey if status == 'active'}
        stages = ''.join(_stage_html(*item) for item in journey)
        next_routes = ''
        if possible:
            names = ', '.join(routes[key]['transfer_identifier'] for key in possible)
            next_routes = f'<p class="map-note">Possible next routes · {escape(names)}</p>'

        for key, live in current.items():
            step = _step(observed.get(key, endpoints.get(key)))
            name = _run_name(run) or live[0]['request_id'] or key[2]
            latest_first = sorted(live, key=lambda attempt: attempt['last_event_time_utc'], reverse=True)
            payload = next((sample for attempt in latest_first if (
                sample := attempt.get('progress') or attempt.get('previous_payload', {}).get('progress')
            )), None)
            actions = _run_link(run, 'Open run timeline') if run['run_id'] else ''
            if admin and run['run_id']:
                actions += _action('watches', 'run:' + run['run_id'], 'Watch run')
            for attempt in live:
                if key in editable and attempt['request_id']:
                    actions += _action('requests', attempt['request_id'],
                                       f'Manage {escape(key[2])} request')
            columns[step if step in steps else None].append(
                f'<li class="map-transfer active"><details><summary><strong>{escape(name)}</strong>'
                f'<small>{escape(key[2])}</small>{payload_cell(payload, compact=True)}</summary>'
                f'<div class="map-transfer-details"><ol class="journey" aria-label="Transfer stages">{stages}</ol>'
                f'{next_routes}{activity_table([(name, attempt) for attempt in live])}'
                f'<div class="map-actions">{actions}</div></div></details></li>'
            )
    return columns


def _recent_completions(runs, now, endpoints, aliases, steps, groups):
    since = now - timedelta(hours=24)
    completed = [(datetime.fromisoformat(run['completed_at_utc']), run) for run in runs
                 if run['run_id'] and run['state'] == 'completed' and run['completed_at_utc']
                 and not any(_active(attempt) for attempt in run['activity'])]
    columns = defaultdict(list)
    for completed_at, run in sorted(completed, key=lambda row: row[0], reverse=True):
        if not since <= completed_at <= now:
            continue
        step = _step(_stage_endpoints(run, endpoints, aliases))
        completion = completed_at.isoformat(' ', timespec='seconds').replace('+00:00', ' UTC')
        columns[step if step in steps else None].append(
            f'<li class="map-transfer completed" title="Completed {escape(completion)}">{_run_link(run)}'
            f'<small>{escape(run["transfer_identifier"])}</small>'
            f'{_run_group_context(run, groups)}</li>'
        )
    return columns


def _flow_columns(nodes, steps):
    """Place each directed step before the later of its two system nodes."""
    columns = []
    preceding = []
    for label in nodes:
        for peer in preceding:
            columns.extend((None, step) for step in ((peer, label), (label, peer)) if step in steps)
        columns.append((label, (label, label)))
        preceding.append(label)
    return columns


def _flow_header(columns, nodes, node_html, steps, scanning_steps, active, completed):
    cells = []
    for index, (system, step) in enumerate(columns):
        head = node_html.get(system, '')
        if step in steps or step is None:
            if step is None:
                title, direction = 'Unmapped routes', 'local'
            elif system:
                title, direction = f'Within {system}', 'local'
            else:
                source, target = step
                title = f'{source} → {target}'
                direction = 'forward' if nodes[source] < nodes[target] else 'reverse'
            states = []
            if active.get(step):
                states.append(('active', 'In progress'))
            if completed.get(step):
                states.append(('completed', 'Completed'))
            if not states:
                states.append(('scanning', 'Scanning') if step in scanning_steps else ('idle', 'No activity'))
            head += ''.join(f'<div class="map-flow-arrow {state}" data-direction="{direction}">'
                            f'<strong>{label}</strong><small>{escape(title)}</small></div>'
                            for state, label in states)
        cells.append(f'<div class="map-flow-step" data-map-step="{index}">{head}</div>')
    return '<div class="map-flow-grid map-flow-top" aria-label="Route steps">' + ''.join(cells) + '</div>'


def _flow_band(identifier, title, columns, runs, empty, period=''):
    header = f'<div class="map-heading"><h2>{title}</h2>{period}</div>'
    if not runs:
        return f'<section id="{identifier}">{header}<p class="empty">{empty}</p></section>'
    cells = ''.join(f'<ul class="map-flow-runs" data-map-step="{index}">'
                    f'{"".join(runs.get(step, ()))}</ul>' for index, (_, step) in enumerate(columns))
    return (f'<section id="{identifier}">{header}'
            f'<div class="map-flow-grid">{cells}</div></section>')


def _configured_route_list(entries, groups):
    if not groups:
        return '<ul class="map-routes" aria-label="Configured routes">' + ''.join(item[-1] for item in entries) + '</ul>'
    members = defaultdict(list)
    for entry in entries:
        members[_route_group(entry[-2], groups)].append(entry[-1])
    contents = []
    for label in (*groups, ''):
        items = members[label]
        if items:
            contents.append(f'<details class="map-route-group"><summary>{escape(label or "Other routes")} '
                            f'<span>{len(items)}</span></summary><ul>{"".join(items)}</ul></details>')
    return '<div class="map-routes" aria-label="Configured route groups">' + ''.join(contents) + '</div>'


def route_map(definitions, all_runs, visible_runs, scheduler, controls, local_runtime_ids, local_system, hosts,
              admin, activity_table, payload_cell, now, groups):
    aliases = _host_aliases(hosts)
    configured = {host['label']: host['kind'] for host in hosts}
    routes = {_route_key(route): route for route in definitions
              if route['enabled'] and route['source_path'] and route['destination_path']}
    endpoints = {key: (_endpoint(route['source_path'], route['system'], aliases),
                       _endpoint(route['destination_path'], route['system'], aliases))
                 for key, route in routes.items()}
    successors = _configured_successors(routes, endpoints)
    labels = {endpoint[0] for pair in endpoints.values() for endpoint in pair}
    nodes = {label: index for index, label in enumerate(
        [host for host in configured if host in labels and configured[host] == 'sequencer'] +
        [host for host in configured if host in labels and configured[host] != 'sequencer'] +
        sorted(labels - configured.keys()))}
    steps = {_step(pair) for pair in endpoints.values()}
    columns = _flow_columns(nodes, steps)
    step_indices = {step: index for index, (_, step) in enumerate(columns)}
    reports = {row['transfer_identifier']: row for row in (scheduler or {}).get('routes', [])}
    active = {_route_key(attempt) for run in all_runs for attempt in run['activity'] if _active(attempt)}
    arrivals = defaultdict(dict)
    host_arrivals = defaultdict(dict)
    for run in visible_runs:
        if not run['run_id']:
            continue
        for delivery in run['deliveries']:
            key = _route_key(delivery)
            if key not in endpoints:
                continue
            endpoint = endpoints[key][1]
            if delivery['destination_path']:
                endpoint = _endpoint(delivery['destination_path'], delivery['system'], aliases)
            stamp = delivery['delivered_at_utc']
            for items in (arrivals[endpoint], host_arrivals[endpoint[0]]):
                previous = items.get(run['run_id'])
                if previous is None or datetime.fromisoformat(stamp) > datetime.fromisoformat(previous[0]):
                    items[run['run_id']] = (stamp, run)

    def latest(items):
        return sorted(items.values(), key=lambda row: datetime.fromisoformat(row[0]), reverse=True)[:3]

    editable = set()
    entries = []
    scans = defaultdict(list)
    scanning_steps = set()
    for route_id, (key, route) in enumerate(routes.items()):
        runtime, system, identifier = key
        local = runtime in local_runtime_ids and (local_system is None or system == local_system)
        if admin and local:
            editable.add(key)
        report = {}
        if local and scheduler and scheduler.get('runtime_id') == runtime:
            report = reports.get(route['flow_group'] or identifier, {})
        fresh = report and scheduler['observation'] == 'recent'
        override = controls['routes'].get(route['flow_group'] or identifier) if local else None
        scanning = (fresh and not override and report['state'] == 'running'
                    and not report.get('incident') and key not in active)
        state = 'Transfer in progress' if key in active else override.title() if override else (
            report['state_label'] if fresh else 'Configured')
        if fresh and not override and report.get('incident'):
            state = report['incident']['reason']
        if report and not fresh:
            report = dict(report, state_label='Last observation · ' + report['state_label'])
        pair = endpoints[key]
        step = _step(pair)
        if scanning:
            scanning_steps.add(step)
            scans[step].append(f'<li class="map-transfer scanning"><strong>{escape(identifier)}</strong></li>')
        elif fresh and not override and (report['state'] == 'failed' or report.get('incident')):
            scans[step].append(f'<li class="map-transfer scan-failed"><strong>{escape(identifier)}</strong>'
                               f'<small>{escape(report.get("incident", {}).get("reason", "Last scan failed"))}</small>'
                               f'<small>{escape(route_history(report, now))}</small></li>')
        entry = _route_entry(route, route_id, pair, nodes, step_indices[step], state, report,
                             latest(arrivals[pair[1]]), key in editable)
        entries.append((key not in active, not scanning, identifier, entry))

    active_runs = _active_transfers(visible_runs, endpoints, successors, aliases, steps, routes,
                                    admin, editable, activity_table, payload_cell)
    completed_runs = _recent_completions(visible_runs, now, endpoints, aliases, steps, groups)
    if None in active_runs or None in completed_runs:
        columns.append((None, None))
    scanning_row = _flow_band('scanning', 'Scanning', columns, scans, 'No current scans or scan failures reported.')
    current = _flow_band('current', 'Active transfers', columns, active_runs, 'No current attempts reported.')
    recent = _flow_band('recent', 'Recently completed', columns, completed_runs,
                        'No completed runs in this view in the last 24 hours.', '<span>Last 24 hours</span>')
    if not columns:
        return ('<section id="routes"><h2>Route map</h2>'
                '<p class="empty">No configured routes in this view.</p></section>' + scanning_row + current + recent)

    node_html = {label: _node(label, configured.get(label, 'server'), index, latest(host_arrivals[label]))
                 for label, index in nodes.items()}
    tracks = ' '.join('minmax(8.875rem,1.3fr)' if step in steps or step is None else 'minmax(8rem,1fr)'
                      for _, step in columns)
    minimum_width = sum(8.875 if step in steps or step is None else 8 for _, step in columns) + .45 * (len(columns) - 1) + 2
    top = _flow_header(columns, nodes, node_html, steps, scanning_steps, active_runs, completed_runs)
    return (
        '<div id="transfer-overview"><section id="routes"><div class="map-heading"><h2>Route map</h2>'
        '<details class="map-route-picker"><summary>Configured routes</summary>'
        '<div class="map-route-panel"><div class="map-filter">'
        '<input id="route-search" type="search" aria-label="Find a route" placeholder="Find a route" hidden>'
        f'<span id="route-count" aria-live="polite">{len(entries)} routes</span></div>'
        + _configured_route_list(sorted(entries), groups) +
        '<p class="map-no-routes map-note" hidden>No routes match.</p></div></details></div>'
        '<div class="map-shell">'
        '<div id="map-inspector" hidden><div class="map-selection"></div>'
        '<button type="button" class="map-close" aria-label="Close details">×</button></div>'
        '<div class="map-preview" hidden></div>'
        '<div class="map-flow-scroll" role="region" aria-label="Route steps and transfers" tabindex="0">'
        f'<div class="map-flow" style="--map-tracks:{tracks};--map-width:{minimum_width:g}rem">'
        f'{top}{scanning_row}{current}{recent}</div></div>'
        '</div></section></div>' + MAP_SCRIPT
    )
