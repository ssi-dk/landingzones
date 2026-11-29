"""Render a host-lane map from configured routes and observed transfer events."""

from collections import defaultdict
from datetime import datetime, timedelta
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


def _run_name(run):
    return run['run_name'] or run['directory'] or run['run_id']


def _run_link(run):
    return f'<a href="/runs/{quote(run["run_id"], safe="")}">{escape(_run_name(run))}</a>'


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


def _inspect_button(label, details, content, classes, *, position='', attrs=''):
    return (
        f'<button type="button" class="map-select {classes}" aria-expanded="false" '
        f'aria-controls="map-inspector" aria-label="{escape(label)}"{position}{attrs}>{content}</button>'
        f'<template><h3>{escape(label)}</h3>{details}</template>'
    )


def _node(endpoint, path, placement, scan, history, report, action):
    host, _, address = endpoint
    segments = address.strip('/').split('/')
    short = '/'.join(segments[-2:]) or '/'
    dot = f'<span class="scan-dot {scan}" aria-hidden="true"></span>' if scan else ''
    description = {'scanning': 'Scanning', 'upcoming': 'Scan upcoming'}.get(scan)
    fields = [('Host', host), ('Folder', path), ('Discovery', description)]
    if report:
        fields.extend([('Last scan (UTC)', report['last_scanned_at_utc']),
                       ('Next scan (UTC)', report['next_due_at_utc'])])
    details = _fields(fields) + '<h4>Recent arrivals <small>UTC</small></h4>' + _route_history(history) + action
    accessible = f' aria-description="{description}"' if description else ''
    return _inspect_button(f'{host} · {short}', details, _icon('folder') +
                           f'<span>{escape(short)}</span>{dot}', 'map-node', position=placement, attrs=accessible)


def _transfer(run, attempt, admin, editable, format_bytes, format_age):
    name = _run_name(run)
    progress = attempt.get('progress') or {}
    done, total = progress.get('bytes_done'), progress.get('bytes_total')
    percent = min(100, max(0, 100 * done / total)) if done is not None and total else None
    meter = ''
    if percent is not None:
        meter = (f'<span class="map-meter" style="--done:{percent:.2f}%" role="img" '
                 f'aria-label="{percent:.1f}% transferred"></span>')
    rate = progress.get('rate_bytes_per_second')
    eta = progress.get('eta_seconds')
    fields = [('Phase', attempt['phase']), ('Observation', attempt['observation']),
              ('Payload', f'{format_bytes(done)} / {format_bytes(total)}' if done is not None else None),
              ('Progress', f'{percent:.1f}%' if percent is not None else None),
              ('Payload rate', f'{format_bytes(rate)}/s' if rate is not None else None),
              ('Copy ETA', format_age(eta) if eta is not None else None)]
    actions = _run_link(run)
    if editable and attempt['request_id']:
        actions += _action('requests', attempt['request_id'], 'Manage transfer')
    if admin:
        actions += _action('watches', 'run:' + run['run_id'], 'Watch run')
    detail = _fields(fields) + _tags(run['tags'], admin) + f'<div class="map-actions">{actions}</div>'
    return ('<div class="map-run">' + _inspect_button(name, detail, _icon('folder') +
            f'<span>{escape(name)}</span>{meter}', 'map-run-button') + _tags(run['tags'][:2]) + '</div>')


def _map_row(route, source, destination, lanes, state, scan, report, active, visible_ids, arrivals, admin, editable, format_bytes, format_age):
    identifier = route['transfer_identifier']
    group = route['flow_group'] or identifier
    first, last = lanes[source[0]], lanes[destination[0]]
    same_lane = first == last
    source_span = 'span 1' if same_lane else 'span 2'
    source_column, destination_column = first * 2 + 1, last * 2 + (2 if same_lane else 1)
    def placement(column, span):
        return f' style="grid-column:{column}/{span}"'
    start = (first + (.25 if same_lane else .5)) * 100 / len(lanes)
    end = (last + (.75 if same_lane else .5)) * 100 / len(lanes)
    line = (f'<span aria-hidden="true" class="map-edge{" reversed" if end < start else ""}" '
            f'style="--left:{min(start, end):.5f}%;--width:{abs(start-end):.5f}%"></span>')
    route_fields = [('State', state), ('Execution system', route['system']), ('Runtime', route['runtime_id']),
                    ('Source', route['source_path']), ('Destination', route['destination_path'])]
    if report:
        route_fields.extend([('Discovery', report['state_label']), ('Last scan (UTC)', report['last_scanned_at_utc']),
                             ('Next scan (UTC)', report['next_due_at_utc'])])
    action = '<div class="map-actions">' + _action('routes', group, 'Manage route') + '</div>' if editable else ''
    detail = _fields(route_fields) + action
    routes = _inspect_button(identifier, detail, f'<span>{escape(identifier)}</span>', 'map-route-button', attrs=f' aria-description="{escape(state)}"')
    runs = ''.join(_transfer(run, attempt, admin, editable, format_bytes, format_age)
                   for run, attempt in active if run['run_id'] in visible_ids)
    source_node = _node(source, route['source_path'], placement(source_column, source_span),
                        scan, arrivals[source], report, action)
    target_node = _node(destination, route['destination_path'], placement(destination_column, source_span),
                        '', arrivals[destination], {}, action)
    strip = f' style="grid-column:{min(first, last)*2 + 1}/{max(first, last)*2 + 3}"'
    style = ('transferring' if active else 'scanning' if scan == 'scanning'
             else 'held' if state in ('Disabled', 'Drain', 'Pause', 'Cancel', 'Held') else 'idle')
    search = escape(' '.join((identifier, group, route['system'], source[0], destination[0],
                             route['source_path'], route['destination_path'])))
    return (f'<div class="map-row {style}" data-route-search="{search}" style="--lanes:{len(lanes)}">'
            f'{line}{source_node}{target_node}<div class="map-route-strip"{strip}>{routes}{runs}</div></div>')


def route_map(definitions, runs, visible_ids, scheduler, controls, local_runtime_ids, local_system, hosts,
              admin, format_bytes, format_age):
    aliases = {alias.casefold().rstrip('.'): (host['label'], host['kind'])
               for host in hosts for alias in host['aliases']}
    configured = {host['label']: host['kind'] for host in hosts}
    endpoints = {_route_key(route): (_endpoint(route['source_path'], route['system'], aliases),
                                    _endpoint(route['destination_path'], route['system'], aliases))
                 for route in definitions if route['source_path'] and route['destination_path']}
    if not endpoints:
        return ('<section id="routes"><h2>Route map</h2>'
                '<p class="empty">No configured routes in this view.</p></section>')
    members = {endpoint[0] for pair in endpoints.values() for endpoint in pair}
    lane_labels = [host for host in configured if host in members] + sorted(members - configured.keys())
    lanes = {label: index for index, label in enumerate(lane_labels)}
    reports = {row['transfer_identifier']: row for row in (scheduler or {}).get('routes', [])}
    active = defaultdict(list)
    arrivals = defaultdict(dict)
    for run in runs:
        if not _run_name(run) or not run['run_id']:
            continue
        for attempt in run['activity']:
            if attempt['ended_at_utc'] is None and attempt['observation'] != 'stale':
                active[_route_key(attempt)].append((run, attempt))
        if run['run_id'] not in visible_ids:
            continue
        for delivery in run['deliveries']:
            key = _route_key(delivery)
            if key not in endpoints:
                continue
            endpoint = endpoints[key][1]
            if delivery['destination_path']:
                endpoint = _endpoint(delivery['destination_path'], delivery['system'], aliases)
            stamp = delivery['delivered_at_utc']
            previous = arrivals[endpoint].get(run['run_id'])
            if previous is None or datetime.fromisoformat(stamp) > datetime.fromisoformat(previous[0]):
                arrivals[endpoint][run['run_id']] = (stamp, run)
    arrivals = defaultdict(list, {endpoint: sorted(items.values(), key=lambda row: datetime.fromisoformat(row[0]), reverse=True)[:3]
                                  for endpoint, items in arrivals.items()})
    rows = []
    for route in definitions:
        key = _route_key(route)
        if key not in endpoints:
            continue
        runtime, system, identifier = key
        local = runtime in local_runtime_ids and (local_system is None or system == local_system)
        report = reports.get(identifier, {}) if local and scheduler and scheduler.get('runtime_id') == runtime else {}
        fresh = report and scheduler['observation'] == 'recent'
        override = controls['routes'].get(route['flow_group'] or identifier) if local else None
        scan = ''
        if route['enabled'] and fresh and not override:
            if report['state'] == 'running' and not active[key]:
                scan = 'scanning'
            elif report['state'] in ('scheduled', 'due', 'deferred'):
                scan = 'upcoming'
        state = 'Transfer in progress' if active[key] else override.title() if override else (
            'Disabled' if not route['enabled'] else report['state_label'] if fresh else 'Configured')
        # A stale snapshot can supply timestamps, but cannot assert current discovery.
        if report and not fresh:
            report = dict(report, state_label='Last observation · ' + report['state_label'])
        row = _map_row(route, *endpoints[key], lanes, state, scan, report, active[key], visible_ids, arrivals,
                       admin, admin and local and route['enabled'], format_bytes, format_age)
        rows.append((not bool(active[key]), scan != 'scanning', not route['enabled'], identifier, row))
    headers = ''.join(
        f'<div class="map-host lane-{i % 5}">{_icon(configured.get(label, "server"))}{escape(label)}</div>'
        for label, i in lanes.items()
    )
    return (
        f'<section id="routes"><div class="map-heading"><h2>Route map</h2>'
        '<div class="map-filter"><input id="route-search" type="search" aria-label="Find a route" placeholder="Find a route" hidden>'
        f'<span id="route-count" aria-live="polite">{len(rows)} routes</span></div></div>'
        f'<div class="map-shell"><div class="map-scroll" tabindex="0" aria-label="Configured transfer routes">'
        f'<div class="map-grid" style="--lanes:{len(lanes)}"><div class="map-hosts">{headers}</div>'
        + ''.join(row[-1] for row in sorted(rows)) + '</div>'
        '<p class="map-no-routes map-note" hidden>No routes match.</p></div>'
        '<div class="map-key"><span><i class="map-swatch swatch-active"></i>In flight</span>'
        '<span><i class="map-swatch"></i>Idle</span><span><i class="map-swatch swatch-held"></i>Held or disabled</span></div>'
        '<div id="map-inspector" hidden><div class="map-selection"></div>'
        '<button type="button" class="map-close" aria-label="Close details">×</button></div></div>'
        '<div class="map-tooltip" aria-hidden="true" hidden></div></section>' + MAP_SCRIPT
    )


def recent_completions(runs, now):
    since = now - timedelta(hours=48)
    completed = [(run['completed_at_utc'], run) for run in runs if run['run_id'] and _run_name(run)
                 and run['completed_at_utc'] and run['state'] == 'completed'
                 and since <= datetime.fromisoformat(run['completed_at_utc'].replace('Z', '+00:00')) <= now]
    completed.sort(key=lambda row: datetime.fromisoformat(row[0]), reverse=True)
    items = ''.join(
        f'<tr><td>{_run_link(run)}</td><td>{escape(run["transfer_identifier"])}</td>'
        f'<td>{_tags(run["tags"]) or "—"}</td><td class="nowrap">{_timestamp(stamp)}</td></tr>'
        for stamp, run in completed[:8]
    )
    if items:
        content = ('<div class="table-scroll"><table><thead><tr><th>Run</th><th>Final route</th><th>Tags</th>'
                   '<th>Completed at (UTC)</th></tr></thead><tbody>' + items + '</tbody></table></div>')
        if len(completed) > 8:
            content += f'<p class="map-note">Showing latest 8 of {len(completed)} · <a href="#history">Run history</a></p>'
    else:
        content = '<p class="empty">No completed runs in this view in the last 48 hours.</p>'
    return ('<section id="recent"><div class="map-heading"><h2>Recently completed</h2>'
            '<span>Last 48 hours</span></div>' + content + '</section>')
