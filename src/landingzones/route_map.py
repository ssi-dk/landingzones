"""Render the report topology and active Transfer Run journeys."""

from collections import defaultdict
from datetime import datetime, timedelta
from fnmatch import fnmatchcase
from html import escape
import posixpath
import re
from urllib.parse import quote, unquote, urlsplit

from .monitoring import _route_key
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
    except ValueError:
        host = None
    if host:
        address = unquote(remote.path).removesuffix('/*')
        identity = aliases.get(host.casefold().rstrip('.'))
        # Keep distinct remote accounts/ports separate unless the deployment names
        # the host explicitly. Always keep each configured path distinct.
        if identity is None:
            return host, remote.netloc, posixpath.normpath(address)
        return identity[0], host if identity[1] == 'sequencer' else '', posixpath.normpath(address)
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
    return _inspect_button(label, detail, content, 'map-node', f' data-node-id="{index}"')


def _route_entry(route, index, pair, nodes, state, report, arrivals, editable):
    identifier = route['transfer_identifier']
    source, destination = pair
    fields = [('State', state), ('Execution system', route['system']), ('Runtime', route['runtime_id']),
              ('Source', route['source_path']), ('Destination', route['destination_path'])]
    if report:
        fields.extend([('Discovery', report['state_label']), ('Last scan (UTC)', report['last_scanned_at_utc']),
                       ('Next scan (UTC)', report['next_due_at_utc'])])
    detail = (_fields(fields) + '<h4>Recent arrivals at destination <small>UTC</small></h4>'
              + _route_history(arrivals))
    if editable:
        detail += '<div class="map-actions">' + _action('routes', route['flow_group'] or identifier, 'Manage route') + '</div>'
    location = f'{source[0]} → {destination[0]}'
    search = ' '.join((identifier, route['flow_group'] or '', route['system'], source[0], destination[0],
                       route['source_path'], route['destination_path']))
    attrs = (f' data-route-id="{index}" data-source="{nodes[source[0]]}" data-target="{nodes[destination[0]]}"'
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
    for key, route in routes.items():
        if route['enabled']:
            sources[key[0], endpoints[key][0]].append(key)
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
        if label := _route_group(identifier, groups):
            members.setdefault(label, identifier)
    return ''.join(f'<small class="run-route-group">{escape(label)} · {escape(identifier)}</small>'
                   for label, identifier in members.items())


def _active_transfers(runs, endpoints, successors, aliases, route_ids, routes, admin, editable, activity_table,
                      groups):
    cards = []
    for run in runs:
        live = [attempt for attempt in run['activity'] if _active(attempt)]
        if not live:
            continue
        journey, possible = _run_journey(run, endpoints, successors, aliases)
        name = _run_name(run) or live[0]['request_id'] or live[0]['transfer_identifier']
        card_id = f'transfer-{len(cards)}'
        stages = ''.join(_stage_html(*item) for item in journey)
        matches = []
        for key, pair, status, _, _ in journey:
            if key in route_ids and pair == endpoints[key]:
                matches.append(f'{route_ids[key]}:{status}')
        detail = activity_table([(name, attempt) for attempt in live])
        actions = _run_link(run, 'Open run timeline') if run['run_id'] else ''
        if admin and run['run_id']:
            actions += _action('watches', 'run:' + run['run_id'], 'Watch run')
        for attempt in live:
            key = _route_key(attempt)
            if key in editable and attempt['request_id']:
                actions += _action('requests', attempt['request_id'],
                                   f'Manage {escape(attempt["transfer_identifier"])} request')
        next_routes = ''
        if possible:
            names = ', '.join(routes[key]['transfer_identifier'] for key in possible)
            next_routes = f'<p class="map-note">Possible next routes · {escape(names)}</p>'
        cards.append(
            f'<article class="transfer-card" id="{card_id}" data-journey-routes="{" ".join(matches)}">'
            f'<details open><summary><span class="transfer-name">{escape(name)}{_run_group_context(run, groups)}</span>'
            f'{_tags(run["tags"][:2])}'
            '<span class="transfer-detail-label">Details</span></summary>'
            f'<ol class="journey" aria-label="Transfer stages">{stages}</ol>{next_routes}'
            f'<div class="transfer-details">{detail}{_tags(run["tags"], admin)}'
            f'<div class="map-actions">{actions}</div></div></details></article>'
        )
    count = f'{len(cards)} run' + ('' if len(cards) == 1 else 's')
    return ('<section id="current"><div class="map-heading"><h2>Active transfers</h2>'
            f'<div class="map-section-tools"><span>{count}</span>{_map_layer("active", checked=True)}</div>'
            '</div><div class="run-list">'
            + (''.join(cards) or '<p class="empty">No current attempts reported.</p>') + '</div></section>')


def _completed_route_ids(run, endpoints, aliases, route_ids):
    matches = []
    for stage in run.get('observed_stages', ()):
        key = _route_key(stage)
        if stage['status'] not in ('delivered', 'completed') or key not in route_ids:
            continue
        pair = _stage_endpoints(stage, endpoints, aliases)
        if (pair[0][0], pair[1][0]) == (endpoints[key][0][0], endpoints[key][1][0]):
            matches.append(f'{route_ids[key]}:completed')
    return ' '.join(matches)


def _map_layer(name, checked=False):
    setting = ' checked' if checked else ''
    return (f'<label class="map-layer" hidden><input type="checkbox" data-map-layer="{name}"{setting} '
            f'aria-label="Show {name} transfers on map"><span class="map-layer-line {name}" aria-hidden="true"></span>'
            'Show on map</label>')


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
              admin, activity_table, now, groups):
    aliases = _host_aliases(hosts)
    configured = {host['label']: host['kind'] for host in hosts}
    routes = {_route_key(route): route for route in definitions if route['source_path'] and route['destination_path']}
    endpoints = {key: (_endpoint(route['source_path'], route['system'], aliases),
                       _endpoint(route['destination_path'], route['system'], aliases))
                 for key, route in routes.items()}
    successors = _configured_successors(routes, endpoints)
    labels = {endpoint[0] for pair in endpoints.values() for endpoint in pair}
    nodes = {label: index for index, label in enumerate(
        [host for host in configured if host in labels] + sorted(labels - configured.keys()))}
    route_ids = {key: index for index, key in enumerate(routes)}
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
    for key, route in routes.items():
        runtime, system, identifier = key
        local = runtime in local_runtime_ids and (local_system is None or system == local_system)
        if admin and local and route['enabled']:
            editable.add(key)
        report = reports.get(identifier, {}) if local and scheduler and scheduler.get('runtime_id') == runtime else {}
        fresh = report and scheduler['observation'] == 'recent'
        override = controls['routes'].get(route['flow_group'] or identifier) if local else None
        scan = ''
        if route['enabled'] and fresh and not override:
            if report['state'] == 'running' and key not in active:
                scan = 'scanning'
            elif report['state'] in ('scheduled', 'due', 'deferred'):
                scan = 'upcoming'
        state = 'Transfer in progress' if key in active else override.title() if override else (
            'Disabled' if not route['enabled'] else report['state_label'] if fresh else 'Configured')
        if report and not fresh:
            report = dict(report, state_label='Last observation · ' + report['state_label'])
        pair = endpoints[key]
        entry = _route_entry(route, route_ids[key], pair, nodes, state, report,
                             latest(arrivals[pair[1]]), key in editable)
        entries.append((key not in active, scan != 'scanning', not route['enabled'], identifier, entry))

    current = _active_transfers(visible_runs, endpoints, successors, aliases, route_ids, routes,
                                admin, editable, activity_table, groups)
    recent = _recent_completions(visible_runs, now, endpoints, aliases, route_ids, groups)
    if not nodes:
        return ('<section id="routes"><h2>Route map</h2>'
                '<p class="empty">No configured routes in this view.</p></section>' + current + recent)

    sequencers, systems = [], []
    for label, index in nodes.items():
        kind = configured.get(label, 'server')
        column = sequencers if kind == 'sequencer' else systems
        column.append(_node(label, kind, index, latest(host_arrivals[label])))
    sequencer_column = (f'<div class="map-sequencers">{"".join(sequencers)}</div>' if sequencers else '')
    columns = ' with-sequencers' if sequencers else ''
    return (
        '<div id="transfer-overview"><section id="routes"><div class="map-heading"><h2>Route map</h2>'
        '<details class="map-route-picker"><summary>Configured routes</summary>'
        '<div class="map-route-panel"><div class="map-filter">'
        '<input id="route-search" type="search" aria-label="Find a route" placeholder="Find a route" hidden>'
        f'<span id="route-count" aria-live="polite">{len(entries)} routes</span></div>'
        + _configured_route_list(sorted(entries), groups) +
        '<p class="map-no-routes map-note" hidden>No routes match.</p></div></details></div>'
        '<div class="map-shell"><div class="map-graph" role="group" aria-label="Connected systems">'
        f'<canvas class="map-connections" aria-hidden="true"></canvas><div class="map-nodes{columns}">'
        + sequencer_column + f'<div class="map-systems">{"".join(systems)}</div></div></div>'
        '<div class="map-preview"><span>Select a system or route to see its details.</span></div>'
        '<div id="map-inspector" hidden><div class="map-selection"></div>'
        '<button type="button" class="map-close" aria-label="Close details">×</button></div>'
        '</div></section>' + current + recent + '</div>' + MAP_SCRIPT
    )


def _recent_completions(runs, now, endpoints, aliases, route_ids, groups):
    since = now - timedelta(hours=24)
    completed = [(run['completed_at_utc'], run) for run in runs if run['run_id'] and _run_name(run)
                 and run['completed_at_utc'] and run['state'] == 'completed'
                 and since <= datetime.fromisoformat(run['completed_at_utc'].replace('Z', '+00:00')) <= now]
    completed.sort(key=lambda row: datetime.fromisoformat(row[0]), reverse=True)
    items = ''.join(
        f'<tr data-journey-routes="{_completed_route_ids(run, endpoints, aliases, route_ids)}">'
        f'<td>{_run_link(run)}{_run_group_context(run, groups)}</td><td>{escape(run["transfer_identifier"])}</td>'
        f'<td>{_tags(run["tags"]) or "—"}</td><td class="nowrap">{_timestamp(stamp)}</td></tr>'
        for stamp, run in completed
    )
    if items:
        content = ('<div class="table-scroll"><table><thead><tr><th>Run</th><th>Final route</th><th>Tags</th>'
                   '<th>Completed at (UTC)</th></tr></thead><tbody>' + items + '</tbody></table></div>')
    else:
        content = '<p class="empty">No completed runs in this view in the last 24 hours.</p>'
    return ('<section id="recent"><div class="map-heading"><h2>Recently completed</h2>'
            f'<div class="map-section-tools"><span>Last 24 hours</span>{_map_layer("completed")}</div></div>'
            + content + '</section>')
