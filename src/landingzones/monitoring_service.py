#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""Live HTTP and JSON views over the Transfer Event monitoring database."""

from html import escape
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from ipaddress import ip_address
import logging
import math
import time
from datetime import datetime, timedelta, timezone
from urllib.parse import parse_qs, parse_qsl, unquote, urlencode, urlsplit

from landingzones.scheduler_status import annotate_routes, read_scheduler_status, route_history
from landingzones.monitoring import (
    AWAITING_DOWNSTREAM, _is_source_rescan, _message_fields, _reported_status, _route_key, ingest_event_spool,
    query_route_activity, query_route_definitions, query_route_heartbeats, query_run_detail, query_run_summaries,
    rescanned_attempts,
)
from landingzones.admin_auth import ADMIN_CHALLENGE, auth_matches, read_credential
from landingzones.operator_dashboard import NOTIFICATION_SCRIPT, admin_controls, apply_action, matching_notifications
from landingzones.operator_state import OperatorState
from landingzones.route_map import detail_journey, route_map
from landingzones.route_map_style import MAP_CSS
from landingzones.transfer_definitions import normalize_tags


FILTER_ARGUMENTS = {
    "runtime_id": "runtime_ids",
    "system": "systems",
    "execution_user": "execution_users",
    "transfer_identifier": "transfer_identifiers",
    "tag": "tags",
    "state": "states",
    "reason_code": "reason_codes",
}
AUTO_REFRESH_SECONDS = 60


def _query_filters(query_string):
    values = parse_qs(query_string, keep_blank_values=False)
    return {
        argument_name: values.get(query_name)
        for query_name, argument_name in FILTER_ARGUMENTS.items()
        if values.get(query_name)
    }


def _show_without_directory(query_string):
    """Return whether the report should include route-only observations."""
    values = parse_qs(query_string, keep_blank_values=False)
    return values.get("show_without_directory", [""])[-1].lower() in (
        "1",
        "true",
        "yes",
    )


def _toggle_url(query_string, show_without_directory, admin=False):
    """Return a report URL that preserves filters while changing visibility."""
    parameters = [
        (name, value)
        for name, value in parse_qsl(query_string, keep_blank_values=True)
        if name != "show_without_directory"
    ]
    if show_without_directory:
        parameters.append(("show_without_directory", "1"))
    encoded = urlencode(parameters)
    path = '/admin' if admin else '/'
    return f"{path}?{encoded}" if encoded else path


def _queried_at_utc():
    """Return the current report-query timestamp in the event format."""
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace(
        "+00:00", "Z"
    )


def _json_response(value, status=200):
    return (
        status,
        {"Content-Type": "application/json; charset=utf-8"},
        json.dumps(value, sort_keys=True),
    )


def _format_age(age_seconds):
    if age_seconds is None:
        return ""
    if age_seconds < 60:
        return "{0}s".format(age_seconds)
    if age_seconds < 3600:
        return "{0}m".format(age_seconds // 60)
    if age_seconds < 86400:
        return "{0}h".format(age_seconds // 3600)
    return "{0}d".format(age_seconds // 86400)


REPORT_CSS = """
:root { color-scheme:light; --ink:#182d31; --sub:#4e666b; --line:#cedad8;
 --paper:#fbfcfa; --panel:#fff; --teal:#09634e; --pale:#dff3e9; --amber:#825917; --red:#993c30; }
* { box-sizing:border-box; }
body { margin:0; background:var(--paper); color:var(--ink); font:15px/1.45 Inter,system-ui,sans-serif; }
a { color:#075e50; text-underline-offset:3px; }
a:hover { color:#023e35; }
a:focus-visible,button:focus-visible,input:focus-visible { outline:3px solid #c08816; outline-offset:3px; }
header { background:#163b39; color:#f3faf5; }
.topbar,main { max-width:1480px; margin:auto; padding:0 clamp(14px,3.3vw,58px); }
.topbar { min-height:50px; display:flex; align-items:center; justify-content:space-between; gap:1rem; }
.brand { color:inherit; font-weight:740; text-decoration:none; letter-spacing:.015em; }
.topbar nav { display:flex; flex-wrap:wrap; justify-content:flex-end; gap:.3rem 1.1rem; }
.topbar nav a { color:#e9f5ee; font-size:.87rem; white-space:nowrap; }
#operator label { display:grid; gap:.25rem; } #operator output { color:var(--teal); }
#operator [hidden] { display:none; }
main { padding-bottom:3rem; }
.page-heading { display:flex; align-items:end; justify-content:space-between; gap:1rem; margin:1.35rem 0 .65rem; }
h1,h2,h3,p { margin:0; } h1 { font-size:clamp(1.7rem,3vw,2.65rem); letter-spacing:-.045em; line-height:1.1; overflow-wrap:anywhere; }
h2 { font-size:1.3rem; letter-spacing:-.025em; margin:1.65rem 0 .7rem; } h3 { font-size:1rem; overflow-wrap:anywhere; }
.stamp,.observation,.muted,small { color:var(--sub); } .stamp { font-size:.8rem; text-align:right; }
.observation,small { display:block; font-size:.8rem; }
.metrics { display:grid; grid-template-columns:repeat(4,minmax(0,1fr)); gap:1px; border:1px solid var(--line);
 border-radius:9px; overflow:hidden; background:var(--line); margin:1rem 0; }
.metric { padding:.75rem 1.1rem; background:var(--panel); }
.metric span,.eyelabel { color:var(--sub); font-size:.78rem; font-weight:600; }
.metric strong { font-variant-numeric:tabular-nums; display:block; font-size:1.7rem; letter-spacing:-.04em; }
.toolbar { display:flex; align-items:center; gap:.5rem; flex-wrap:wrap; margin:1rem 0; }
input,button,select { font:inherit; border-radius:5px; border:1px solid #9aaca8; padding:.36rem .65rem; }
select { background:#fff; color:var(--ink); }
input { background:white; width:min(26rem,100%); } button { background:#eaf0ec; cursor:pointer; color:var(--ink); }
.run-list { display:grid; gap:.6rem; }
.run { background:var(--panel); border:1px solid var(--line); border-left:4px solid #3f8974; border-radius:6px;
 display:grid; grid-template-columns:minmax(170px,1.65fr) minmax(145px,1.2fr) minmax(96px,.75fr) minmax(110px,.9fr) minmax(110px,.9fr);
 align-items:center; gap:1rem; padding:.9rem 1.05rem; }
.run h3 a { text-decoration:none; } .run h3 a:hover { text-decoration:underline; }
.run.stale { border-left-color:#b48435; } .run .route { overflow-wrap:anywhere; }
.value { font-weight:620; font-variant-numeric:tabular-nums; } .badge { display:inline-block; border-radius:4px; background:var(--pale); color:#115b48; padding:.1rem .45rem; font-size:.78rem; font-weight:680; }
.stale .badge { background:#fbefce; color:#78531a; }
progress { width:100%; height:.44rem; display:block; accent-color:var(--teal); margin:.3rem 0; }
.empty { background:#f0f4f0; color:var(--sub); padding:.9rem 1rem; border:1px dashed var(--line); border-radius:6px; }
.table-scroll { overflow-x:auto; } table { border-collapse:collapse; width:100%; background:var(--panel); font-size:.85rem; }
th,td { border-bottom:1px solid var(--line); padding:.55rem .65rem; vertical-align:top; text-align:left; }
th { font-weight:650; background:#eef3f0; white-space:nowrap; } .nowrap { white-space:nowrap; font-variant-numeric:tabular-nums; }
td { overflow-wrap:anywhere; } td progress { min-width:5rem; }
.transfer-paths th:nth-child(2),.transfer-paths th:nth-child(3) { width:34%; }
.transfer-paths code { overflow-wrap:anywhere; }
.transfer-paths tr:target { background:#e9f4ed; }
.progress-complete {color:var(--teal);} .progress-active {color:var(--amber);} .progress-failed {color:var(--red);}
.trace { margin:.65rem 0; font-size:.84rem; } .alerts { padding:0; margin:0; list-style:none; }
.alerts li { background:#fff; border-left:3px solid #b07938; border-bottom:1px solid var(--line); padding:.55rem .85rem; }
@media(max-width:900px) { .run {grid-template-columns:2fr 1.6fr 1fr;} .run .timing,.run .seen {align-self:start;} }
@media(max-width:600px) { .run {grid-template-columns:1fr 1fr;gap:.65rem;} .run .identity {grid-column:1/-1;}
 .metrics {grid-template-columns:repeat(2,minmax(0,1fr));} .metric {padding:.65rem;}
 .metric strong {font-size:1.25rem;} .page-heading {align-items:start;flex-direction:column;} .stamp{text-align:left;}
 .topbar {align-items:start; padding-block:.55rem;} .brand {white-space:nowrap;}
 .topbar nav {gap:.25rem .55rem;} .topbar nav a {font-size:.75rem;} }
"""


def _page(title, content, queried_at_utc=None, discovery=False, admin=False, admin_available=False):
    stamp = escape(queried_at_utc or _queried_at_utc())
    overview = title == "Landing Zones Transfer Runs"
    nav = ('<nav aria-label="Run views"><a href="#routes">Map</a><a href="#current">Active transfers</a>'
           '<a href="#recent">Recently completed</a><a href="#attention">Needs attention</a>'
           '<a href="#history">History</a></nav>'
           if overview else '<nav><a href="/">All runs</a></nav>')
    if overview and discovery:
        nav = nav.replace('<a href="#history">', '<a href="#discovery">Route discovery</a><a href="#history">')
    if overview and admin_available:
        view = '<a href="/">Read-only view</a>' if admin else '<a href="/admin">Admin view</a>'
        nav = nav.replace('</nav>', view + '</nav>')
    heading = ('Transfer administration' if admin else 'Transfer runs') if overview else escape(title)
    refresh_meta = '' if admin else f'<meta http-equiv="refresh" content="{AUTO_REFRESH_SECONDS}">'
    refresh_text = '<a href="">Refresh</a>' if admin else f'Auto-refreshes every {AUTO_REFRESH_SECONDS} seconds. <a href="">Refresh now</a>'
    return f"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
{refresh_meta}
<title>{escape(title)}</title><style>{REPORT_CSS}{MAP_CSS}</style></head><body>
<header><div class="topbar"><a class="brand" href="/">Landing Zones</a>{nav}</div></header>
<main><div class="page-heading"><h1>{heading}</h1><p class="stamp">Last queried: {stamp}<br>
{refresh_text}</p></div>{content}</main></body></html>"""


def _progress_text(run):
    """Return the operator-facing state and current or failed lifecycle step."""
    state = run["state"]
    if state == AWAITING_DOWNSTREAM:
        return "route complete · " + state
    if state in ("completed", "route completed"):
        return state
    if state in ("paused", "cancelled"):
        return state.capitalize()
    phase = (
        run["latest_failure_phase"]
        if "failed" in state
        else run["current_phase"]
    )
    if phase:
        if "failed" in state:
            return "{0} at {1}".format(state, phase)
        return "{0} ({1})".format(state, phase)
    return state


def _progress_class(state):
    """Return a stable CSS class for the high-level run state."""
    if state == "completed":
        return "progress-complete"
    if "failed" in state:
        return "progress-failed"
    if state in ("in progress", "delivered with cleanup pending", "delivered with submission pending", "waiting"):
        return "progress-active"
    return ""


def _format_bytes(number):
    if number is None:
        return "—"
    for unit in ("B", "kB", "MB", "GB", "TB", "PB", "EB"):
        if number < 1000 or unit == "EB":
            return "{:g} {}".format(round(number, 1), unit)
        number /= 1000


def _copy_average(progress):
    if not progress or 'average_bytes_per_second' not in progress:
        return '—'
    seconds = progress['copy_seconds']
    duration = f'{seconds:.2f} s' if seconds >= 1 else f'{seconds * 1000:.2f} ms'
    return (f'<span class="nowrap">{_format_bytes(progress["average_bytes_per_second"])}/s</span>'
            f'<small class="muted observation">{duration} copying</small>')


def _payload_cell(progress, *, compact=False):
    if not progress:
        return "" if compact else "No byte measurements"
    done, total = progress["bytes_done"], progress["bytes_total"]
    label = "{} / {}".format(_format_bytes(done), _format_bytes(total))
    count = progress["files_total"]
    files = f'{count:,} file{"" if count == 1 else "s"}' if count is not None else ""
    if compact:
        byte_label = label if done is not None or total is not None else ""
        summary = " · ".join(filter(None, (byte_label, files)))
        return f'<small>{summary}</small>' if summary else ""
    if files:
        label += f'<small class="muted observation">{files}</small>'
    if done is not None and total:
        label += '<progress aria-label="Payload bytes transferred" value="{}" max="{}"></progress>'.format(done, total)
    return label


def _activity_table(rows, include_package):
    heading = "<th>Package</th>" if include_package else ""
    body = []
    for name, item in rows:
        package = ""
        if include_package:
            package = '<td><a href="/runs/{}">{}</a></td>'.format(escape(item["run_id"]), escape(name))
        phase = escape(item["phase"])
        if item["phase"] == "promotion":
            phase = "publication (promotion)"
        sample = item.get("progress") or {}
        previous = item.get("previous_payload", {})
        payload = _payload_cell(sample or previous.get("progress"))
        if previous.get("progress"):
            payload += '<small class="observation muted">Last transfer attempt</small>'
        if item["measurement"] == "stale":
            payload += '<small class="observation progress-active">Stale byte sample</small>'
        stamp = item["sampled_at_utc"] or previous.get("sampled_at_utc")
        if stamp:
            payload += '<small class="observation muted">Sampled {}</small>'.format(escape(stamp))
        observation = {"last reported":"Last reported", "recent":"Recently observed",
                       "stale":"Stale observation", "ended":"Ended"}[item["observation"]]
        rate = sample.get("rate_bytes_per_second")
        eta = sample.get("eta_seconds")
        body.append(
            '<tr>{}<td>{}<small class="muted observation">{}</small></td>'
            '<td>{}<small class="muted observation">{}</small></td><td>{}</td>'
            '<td>{}</td><td class="nowrap">{}</td><td>{}</td><td>{}'
            '<small class="muted observation">{}</small></td></tr>'.format(
                package, escape(item["transfer_identifier"]), escape(item["runtime_id"]),
                phase, escape(item["status"]), _format_age(item["elapsed_seconds"]), payload,
                _format_bytes(rate) + "/s" if rate is not None else _copy_average(sample),
                _format_age(int(eta)) if eta is not None else "—", observation,
                escape(item["last_event_time_utc"])))
    return ('<div class="table-scroll"><table><thead><tr>' + heading +
            '<th>Route</th><th>Phase</th><th>Elapsed</th><th>Payload bytes</th>'
            '<th>Rate / copy average</th><th>Payload ETA</th><th>Last observation</th>'
            '</tr></thead><tbody>' + "".join(body) + '</tbody></table></div>')


def _run_card(name, item, now):
    live = item["observation"]
    phase = {"transfer": "Transfer", "promotion": "Publication", "cleanup": "Source cleanup"}.get(
        item["phase"], item["phase"].title())
    sample = item.get("progress") or {}
    previous = item.get("previous_payload", {}).get("progress") or {}
    counts = sample or previous
    done, total = counts.get("bytes_done"), counts.get("bytes_total")
    pct = f"{100 * done / total:.0f}%" if done is not None and total else "—"
    rate, eta = sample.get("rate_bytes_per_second"), sample.get("eta_seconds")
    rate_text = _format_bytes(rate) + "/s" if rate is not None else "—"
    eta_text = _format_age(int(eta)) if eta is not None else "—"
    stamp = item["last_event_time_utc"]
    last = datetime.fromisoformat(stamp.replace("Z", "+00:00"))
    age = max(0, int((now - last).total_seconds()))
    observed = {"recent":"Reporting", "stale":"Stale observation",
                "last reported":"Last reported", "ended":"Ended"}[live]
    payload = _payload_cell(counts)
    if item["measurement"] == "stale":
        payload += '<small>Stale byte sample</small>'
    return (f'<article class="run {escape(live)}"><div class="identity"><h3><a href="/runs/{escape(item["run_id"])}">'
            f'{escape(name)}</a></h3><small class="route">{escape(item["transfer_identifier"])}</small>'
            f'<span class="badge">{escape(phase)}</span></div>'
            f'<div><span class="eyelabel">Payload · {pct}</span><div>{payload}</div></div>'
            f'<div><span class="eyelabel">Payload rate</span><div class="value">{rate_text}</div>'
            f'<small>Copy ETA {eta_text}</small></div><div class="timing"><span class="eyelabel">Phase elapsed</span>'
            f'<div class="value">{_format_age(item["elapsed_seconds"])}</div></div>'
            f'<div class="seen"><span class="eyelabel">{observed}</span><div title="{escape(stamp)}">{_format_age(age)} ago</div>'
            f'<small>{escape(item["system"])}</small></div></article>')


def _search_form(query_string, tags, admin=False):
    pairs = parse_qsl(query_string, keep_blank_values=False)
    current = dict(pairs).get('q', '')
    current_tags = set(normalize_tags([v for k, v in pairs if k == 'tag']))
    options = ''.join(f'<option value="{escape(tag)}"{' selected' if tag in current_tags else ''}>{escape(tag)}</option>'
                      for tag in sorted(set(tags) | current_tags))
    keep = ''.join(f'<input type="hidden" name="{escape(k)}" value="{escape(v)}">'
                   for k, v in pairs if k not in ('q', 'tag'))
    path = '/admin' if admin else '/'
    clear_url = path + '?' + urlencode([(k, v) for k, v in pairs if k not in ('q', 'tag')])
    clear = f'<a href="{escape(clear_url)}">Clear filters</a>' if current or current_tags else ''
    return (f'<form class="toolbar" action="{path}" method="get">{keep}<label for="run-search">Find a run</label>'
            f'<input id="run-search" name="q" type="search" placeholder="Package, route or host" '
            f'value="{escape(current)}"><label for="run-tag">Tag</label><select id="run-tag" name="tag">'
            f'<option value="">All tags</option>{options}</select><button>Filter</button>{clear}</form>')


def _scheduler_section(status):
    if status is None:
        return ''
    title = '<section id="discovery"><h2>Route discovery</h2>'
    if status['observation'] == 'unavailable':
        return title + '<p class="empty">The scheduler status could not be read.</p></section>'
    stamp = escape(status['observed_at_utc'])
    if status['observation'] == 'held':
        heading = 'Scheduler held'
    elif status['observation'] == 'stale':
        heading = 'Stale scheduler observation'
    elif not status['enabled'] and status['running_routes']:
        heading = 'Scheduler held · draining active routes'
    elif not status['enabled']:
        heading = 'Scheduler held'
    else:
        heading = 'Scheduler enabled'
    discoveries = status.get('max_concurrent_discoveries')
    workers = (f'{status["running_routes"]} active route workers · '
               f'{discoveries} discovery slots · {status["max_concurrent_transfers"]} transfer slots'
               if discoveries is not None else
               f'{status["running_routes"]} of {status["max_concurrent_transfers"]} slots in use at observation')
    overview = (f'<p><strong>{heading}</strong> · {escape(status["runtime_id"])} · '
                f'Last observed {stamp}</p><p class="muted">'
                f'{workers} · '
                f'Discovery interval {status["discovery_interval_seconds"]}s</p>')
    rows = []
    for route in status['routes']:
        fields = (route['transfer_identifier'], route['state_label'], route['last_scanned_at_utc'],
                  route.get('last_success_at_utc'), route.get('last_transfer_at_utc'), route.get('failed_since_utc'),
                  route['next_due_at_utc'], route['started_at_utc'], route['worker_pid'])
        rows.append('<tr>' + ''.join(f'<td>{escape(str(value)) if value is not None else "—"}</td>'
                                     for value in fields) + '</tr>')
    if not rows:
        rows.append('<tr><td colspan="9">No matching discovery routes.</td></tr>')
    return (title + overview + '<div class="table-scroll"><table><thead><tr><th>Route</th>'
            '<th>Reported state</th><th>Last scan finished</th><th>Last successful check</th>'
            '<th>Last completed transfer</th><th>Failing since</th><th>Next due</th><th>Scan started</th>'
            '<th>Worker PID</th></tr></thead><tbody>' + ''.join(rows) + '</tbody></table></div></section>')


def _heartbeat_section(rows):
    if not rows:
        return ''
    entries = []
    for row in rows:
        status = 'Passed' if row['status'] == 'passed' else 'Failed'
        style = 'progress-complete' if status == 'Passed' else 'progress-failed'
        stamp = escape(row['event_time_utc'])
        interval = row['interval_seconds']
        interval_text = f'{interval:,} s' if type(interval) is int else '—'
        entries.append(f'<tr><td>{escape(row["transfer_identifier"])}</td><td>{escape(row["system"])}</td>'
                       f'<td>{escape(row["runtime_id"])}</td><td class="nowrap"><time>{stamp}</time></td>'
                       f'<td>{interval_text}</td>'
                       f'<td><strong class="{style}">{status}</strong><small>{escape(row["detail"] or "")}</small></td></tr>')
    return ('<section id="heartbeats"><h2>Route heartbeats</h2><div class="table-scroll"><table>'
            '<thead><tr><th>Route</th><th>System</th><th>Runtime</th><th>Last check (UTC)</th>'
            '<th>Interval</th><th>Result</th></tr></thead><tbody>' + ''.join(entries) + '</tbody></table></div></section>')


def _render_runs(
    runs,
    query_string="",
    show_without_directory=False,
    queried_at_utc=None,
    scheduler=None,
    definitions=(),
    operator=None,
    admin=False,
    admin_available=False,
    routes=(),
    local_runtime_ids=(),
    local_system=None,
    map_hosts=(),
    heartbeats=(),
    now=None,
    route_groups=None,
):
    operator = operator or {'runtime': '', 'routes': {}, 'requests': {}, 'acknowledged': {}, 'watches': {}}
    now = now or datetime.fromisoformat((queried_at_utc or _queried_at_utc()).replace("Z", "+00:00"))
    all_runs = runs
    tags = {tag for run in runs for tag in run["tags"]}
    notifications = matching_notifications(runs, operator['watches'])
    search = parse_qs(query_string).get('q', [''])[-1].strip().casefold()
    wanted = set(normalize_tags(parse_qs(query_string).get('tag', [])))
    if wanted:
        runs = [run for run in runs if wanted.intersection(run['tags'])]
    if search:
        runs = [run for run in runs if any(search in (str(value or '').casefold()) for value in
                [run['directory'], run['run_name'], run['system'], run['runtime_id'], run['transfer_identifier'],
                 *(item[key] for item in run['activity'] for key in ('transfer_identifier', 'system'))])]
    hidden_runs = [run for run in runs if not (run["directory"] or run["run_name"])]
    visible_runs = runs if show_without_directory else [
        run for run in runs if run["directory"] or run["run_name"]
    ]
    transfer_runs = [run for run in runs if show_without_directory or run['run_id']
                     or run['directory'] or run['run_name']]
    overview = route_map(definitions, all_runs, transfer_runs, scheduler, operator, local_runtime_ids,
                         local_system, map_hosts, admin, lambda rows: _activity_table(rows, include_package=False),
                         _payload_cell, now, route_groups or {})
    hidden_errors = [run for run in hidden_runs if "failed" in run["state"]]
    current_by_run = [[item for item in run['activity']
                       if item['ended_at_utc'] is None and item['observation'] != 'stale'] for run in transfer_runs]
    active = [item for attempts in current_by_run for item in attempts]
    active_count = sum(bool(attempts) for attempts in current_by_run)
    stale = []
    failed = []
    issues = {}
    reports = {row['transfer_identifier']: row for row in (scheduler or {}).get('routes', [])}

    def local_report(item):
        if (scheduler and scheduler.get('runtime_id') == item['runtime_id']
                and (local_system is None or item['system'] == local_system)):
            return reports.get(item.get('flow_group') or item['transfer_identifier'])

    rows = []
    for run in visible_runs:
        run_id = run["run_id"]
        directory_value = escape(run["directory"] or run["run_name"] or "—")
        if run_id:
            directory_value = '<a href="/runs/{0}">{1}</a>'.format(
                escape(run_id),
                directory_value,
            )
            if admin:
                directory_value += f' <button type="button" data-watch="run:{escape(run_id)}">Watch</button>'
        failure = ""
        if run["latest_failure_phase"]:
            failure = run["latest_failure_phase"]
            if run["reason_code"]:
                failure = "{0}: {1}".format(failure, run["reason_code"])
        elif run["reason_code"]:
            failure = run["reason_code"]
        if run["exit_code"] is not None:
            failure = "{0} (exit {1})".format(
                failure or "failure",
                run["exit_code"],
            )
        if run["message"]:
            failure = "{0}: {1}".format(
                failure or "failure",
                run["message"],
            )
        activity = run["activity"]
        for item in activity:
            if item["ended_at_utc"] is None:
                run_name = run["run_name"] or run["directory"] or run_id
                if item["observation"] == "stale":
                    report = local_report(item)
                    if report and report.get('incident', {}).get('reason') == 'No worker response':
                        # Keep the attempt in history without duplicating its silence alert.
                        continue
                    issue = item['attempt_id']
                    issues[issue] = f"{run_name} · stale {item['phase']}"
                    if issue not in operator['acknowledged']:
                        stale.append((run_name, item))
        history_warning = 'Warning · Changed source rescanned' if run.get('source_rescan_warning') else ''
        if "failed" in run["state"] and run.get('issue_id'):
            issues[run['issue_id']] = f"{run['run_name'] or run['directory']} · {run['transfer_identifier']}"
        if admin and 'failed' in run['state']:
            for attempt in activity:
                request_id = attempt['request_id']
                if (not request_id or not attempt.get('source_changed')
                        or (attempt.get('flow_group') or attempt['transfer_identifier']) not in routes
                        or attempt['runtime_id'] not in local_runtime_ids
                        or (local_system is not None and attempt['system'] != local_system)):
                    continue
                directory_value += (f' <button type="button" data-control-scope="requests" '
                                    f'data-control-target="{escape(request_id)}" data-control-action="rescan">'
                                    'Rescan and retry</button>')
                queued = operator.get('rescans', {}).get(request_id, {})
                if queued.get('attempt_id') == attempt['attempt_id']:
                    message = queued.get('error') or 'Rescan queued'
                    directory_value += f'<small>{escape(message)}</small>'
        if "failed" in run["state"] and run.get('issue_id') not in operator['acknowledged']:
            if admin and run.get('issue_id'):
                directory_value += f' <button type="button" data-issue="{escape(run["issue_id"])}">Acknowledge</button>'
            report = local_report(run)
            if report:
                failure = ' · '.join(filter(None, (failure, route_history(report, now))))
            failed.append((directory_value, escape(run["transfer_identifier"]),
                           escape(_progress_text(run)), escape(failure)))
        current = next((a for a in reversed(activity) if a["runtime_id"] == run["runtime_id"]
                        and a["system"] == run["system"] and a["transfer_identifier"] == run["transfer_identifier"]), {})
        payload = current.get("progress") or current.get("previous_payload", {}).get("progress")
        rows.append(
            "<tr>"
            "<td>{0}</td><td>{1}</td><td>{2}</td><td>{3}</td>"
            "<td>{4}</td><td>{5}</td><td>{6}</td><td>{7}</td>"
            "<td>{8}</td><td>{9}</td><td>{10}</td><td>{11}</td><td>{12}</td><td>{13}</td><td>{14}</td><td>{15}</td>"
            "</tr>".format(
                directory_value,
                escape(run["runtime_id"]),
                escape(run["system"]),
                escape(run["execution_user"]),
                escape(run["transfer_identifier"]),
                "yes" if run["enabled"] else ("no" if run["enabled"] is False else ""),
                '<strong class="{0}">{1}</strong>'.format(
                    _progress_class(run["state"]),
                    escape(_progress_text(run)),
                ),
                escape(run["last_event_time_utc"] or ""),
                escape(run.get("completed_at_utc") or "—"),
                escape(_format_age(run["run_age_seconds"])),
                (
                    str(run["attempt_count"])
                    if run["attempt_count"] is not None
                    else "unknown"
                ),
                escape(' · '.join(filter(None, (failure, history_warning)))),
                _payload_cell(payload) if payload else "—",
                _copy_average(payload),
                ' '.join(f'<button type="button" data-watch="tag:{escape(tag)}">{escape(tag)}</button>'
                         for tag in run['tags']) if admin else escape(', '.join(run['tags'])),
                escape(run.get('destination_path') or '—'),
            )
        )
    if not rows:
        rows.append('<tr><td colspan="16" class="muted">No matching runs.</td></tr>')
    table = (
        "<table><thead><tr><th>Directory</th><th>Runtime ID</th><th>System</th>"
        "<th>Execution user</th><th>Route</th><th>Enabled</th><th>Progress / step</th>"
        "<th>Last event</th><th>Completed at (UTC)</th><th>Run age</th><th>Attempts</th><th>Latest diagnostic</th><th>Last payload</th><th>Avg. copy rate</th><th>Tags</th><th>Destination</th>"
        "</tr></thead><tbody>{0}</tbody></table>"
    ).format("".join(rows))
    if show_without_directory:
        toggle = '<a href="{0}">Hide transfers without directories</a>'.format(
            escape(_toggle_url(query_string, False, admin))
        )
        visibility = "Showing transfers with and without directories. {0}.".format(
            toggle
        )
    elif hidden_runs:
        hidden_description = "{0} transfer{1} without a directory hidden".format(
            len(hidden_runs), "s" if len(hidden_runs) != 1 else ""
        )
        if hidden_errors:
            hidden_description += " · ⚠️ {0} hidden error{1}".format(
                len(hidden_errors), "s" if len(hidden_errors) != 1 else ""
            )
        toggle = '<a href="{0}">Show them</a>'.format(
            escape(_toggle_url(query_string, True, admin))
        )
        visibility = "{0}. {1}.".format(hidden_description, toggle)
    else:
        visibility = "Showing runs with a package name or directory."
    controls = '<p class="muted">{0}</p>'.format(visibility)
    measured = [a['progress']['rate_bytes_per_second'] for a in active if
                a['phase'] == 'transfer' and a['measurement'] == 'recent' and
                (a.get('progress') or {}).get('rate_bytes_per_second') is not None]
    speed = _format_bytes(sum(measured)) + '/s' if measured else '—'
    since = now - timedelta(hours=48)
    successes = sum(
        1 for run, attempts in zip(transfer_runs, current_by_run)
        if run['run_id'] and run['state'] == 'completed' and not attempts and run['completed_at_utc']
        and since <= datetime.fromisoformat(run['completed_at_utc']) <= now
    )
    failures = sum(run.get('failures_last_48h', 0) for run in runs)
    metrics = ('<section class="metrics" aria-label="Transfer dashboard">'
               '<div class="metric" title="Successfully completed runs in this view">'
               f'<span>Successes · last 48 hours</span><strong>{successes}</strong></div>'
               f'<div class="metric" title="Sum of recent payload rates across {len(measured)} attempts">'
               f'<span>Current transfer rate</span><strong>{speed}</strong></div>'
               '<div class="metric" title="Distinct failed attempts and transfer checks in this view">'
               f'<span>Failures · last 48 hours</span><strong>{failures}</strong></div>'
               '<div class="metric" title="Runs with at least one current attempt">'
               f'<span>Active transfers</span><strong>{active_count}</strong></div></section>')
    attention = ''.join(_run_card(name, item, now) for name, item in stale)
    incidents = []
    for row in (scheduler or {}).get('routes', []):
        incident = row.get('incident')
        if not incident or operator['runtime'] or operator['routes'].get(row['transfer_identifier']):
            continue
        key = incident['id']
        name = row['transfer_identifier']
        issues[key] = f"{name} · {incident['reason']}"
        if key in operator['acknowledged']:
            continue
        since = datetime.fromisoformat(incident['since_utc'].replace('Z', '+00:00'))
        hours, minutes = divmod(int((now - since).total_seconds() // 60), 60)
        acknowledge = f' <button type="button" data-issue="{escape(key)}">Acknowledge</button>' if admin else ''
        incidents.append(f'<li>{escape(name)} · <strong class="progress-failed">{escape(incident["reason"])} '
                         f'for {hours}h {minutes}m</strong> · since {since:%Y-%m-%d %H:%M} UTC{acknowledge}'
                         f'<br><small>{escape(route_history(row, now))}</small></li>')
    if incidents:
        attention = '<ul class="alerts">' + ''.join(incidents) + '</ul>' + attention
    if failed:
        attention += '<ul class="alerts">' + ''.join(
            f'<li>{name} · {route} <strong class="progress-failed">{state}</strong><small>{diagnostic}</small></li>'
            for name, route, state, diagnostic in failed[:8]) + '</ul>'
        if len(failed) > 8:
            attention += '<a href="#history">See remaining failed runs in history</a>'
    notices = ''
    if operator['watches']:
        items = ''.join(f'<li data-completion="{escape(run_id)}:{escape(stamp)}"><a href="/runs/{escape(run_id)}">'
                        f'{escape(label)}</a> completed <time>{escape(stamp)}</time></li>'
                        for stamp, run_id, label in notifications[:15])
        notices = ('<section><h2>Completion notifications</h2>'
                   '<button type="button" id="desktop-notifications" hidden>Enable desktop notifications</button>'
                   + ('<ul class="alerts">' + items + '</ul>' if items else '<p class="empty">No watched completions.</p>')
                   + '</section>' + NOTIFICATION_SCRIPT)
    administration = admin_controls(routes, all_runs, issues, operator, local_system) if admin else ''
    return _page(
        "Landing Zones Transfer Runs", metrics + _search_form(query_string, tags, admin) + overview +
        _heartbeat_section(heartbeats) + administration + notices +
        '<section id="attention"><h2>Needs attention</h2><div class="run-list">' +
        (attention or '<p class="empty">No failed runs or stale attempts in this view.</p>') + '</div></section>' +
        _scheduler_section(scheduler) + '<section id="history"><h2>Run history</h2>' + controls +
        '<div class="table-scroll">' + table + '</div></section>', queried_at_utc=queried_at_utc,
        discovery=scheduler is not None, admin=admin, admin_available=admin_available)



def _transfer_path_cell(path):
    endpoint = ''
    if path and '://' in path:
        try:
            address = urlsplit(path)
        except ValueError:
            address = None
        if address and address.netloc:
            account, separator, host = address.netloc.rpartition('@')
            endpoint = account.split(':', 1)[0] + separator + host
            path = address.path or '/'
    return f'<code>{escape(path or "—")}</code>' + (f'<small>{escape(endpoint)}</small>' if endpoint else '')


def _detail_event_status(event, fields, resolved):
    if _is_source_rescan(event, fields):
        return 'warning'
    if event['status'] == 'failed' and (*_route_key(event), event['attempt_id']) in resolved:
        return 'warning (originally failed)'
    return _reported_status(event, fields)


def _detail_event_diagnostic(event, fields):
    diagnostic = event['reason_code'] or ''
    if event['exit_code'] is not None:
        diagnostic = f"{diagnostic} exit={event['exit_code']}".strip()
    message = fields.get('detail', event['message'])
    if isinstance(message, str) and message:
        diagnostic = f'{diagnostic} {message}'.strip()
    return diagnostic


def _observed_hops(timeline, attempts, resolved):
    paths = {}
    latest = None
    for event in timeline:
        source, destination = event['source_path'], event['destination_path']
        if not (source or destination):
            continue
        # Generated scripts record full paths. Native events record queue roots and a payload name.
        if not event['directory'] and event['run_name']:
            folder = '/' + event['run_name']
            source = source.rstrip('/') + folder if source else None
            destination = destination.rstrip('/') + folder if destination else None
        paths[(*_route_key(event), source, destination)] = event
        latest = event
    observations = {(*_route_key(item), item['attempt_id'], item['phase']): item['observation']
                    for item in attempts if item['is_current']}
    hops = []
    for index, ((_, _, _, source, destination), event) in enumerate(paths.items(), 1):
        fields = _message_fields(event)
        status = _detail_event_status(event, fields, resolved)
        observation = observations.get((*_route_key(event), event['attempt_id'], event['phase']))
        state, label = status.split(' ', 1)[0], status.capitalize()
        if status == 'started':
            state, label = ('stale', 'Stale observation') if observation == 'stale' else ('active', 'In progress')
            if observation not in ('stale', 'recent', 'last reported'):
                state, label = 'observed', 'Last reported'
        hops.append(dict(event=event, row_id=f'transfer-hop-{index}', source=source, destination=destination,
                         status=status, state=state, label=label, latest=event is latest,
                         diagnostic=_detail_event_diagnostic(event, fields)))
    return hops


def _transfer_paths(hops):
    heading = '<h2>Transfer paths</h2>'
    if not hops:
        return heading + '<p class="empty">No paths were recorded for this run.</p>'
    rows = []
    for hop in hops:
        event, status, diagnostic = hop['event'], hop['status'], hop['diagnostic']
        phase = 'publication' if event['phase'] == 'promotion' else event['phase']
        status_class = _progress_class('in progress' if status == 'started' else status)
        if status.startswith('warning'):
            status_class = 'progress-active'
        rows.append(
            f'<tr id="{hop["row_id"]}"><td>{escape(event["transfer_identifier"])}'
            f'<small>{escape(event["system"])}</small></td>'
            f'<td>{_transfer_path_cell(hop["source"])}</td><td>{_transfer_path_cell(hop["destination"])}</td>'
            f'<td><strong class="{status_class}">{escape(status.capitalize())}</strong>'
            f'<small>{escape(phase.capitalize())}</small>'
            + (f'<small>{escape(diagnostic)}</small>' if diagnostic else '') + '</td></tr>'
        )
    return (heading + '<div class="table-scroll"><table class="transfer-paths"><thead>'
            '<tr><th>Hop</th><th>From path</th><th>To path</th><th>Last status</th></tr></thead>'
            '<tbody>' + ''.join(rows) + '</tbody></table></div>')


def _render_detail(detail, queried_at_utc=None, hosts=()):
    rows = []
    resolved = rescanned_attempts(detail['timeline'])
    hops = _observed_hops(detail['timeline'], detail['attempts'], resolved)
    for event in detail["timeline"]:
        fields = _message_fields(event)
        if event["status"] == "started" and (fields.get("heartbeat") is True
                or isinstance(fields.get("progress"), dict) and fields["progress"].get("bytes_done") is not None):
            continue
        rows.append(
            "<tr><td>{0}</td><td>{1}</td><td>{2}</td><td>{3}</td>"
            "<td>{4}</td><td>{5}</td></tr>".format(
                escape(event["event_time_utc"]),
                escape(event["transfer_identifier"]),
                escape(_detail_event_status(event, fields, resolved)),
                escape(event["phase"]),
                escape(event["attempt_id"] or ""),
                escape(_detail_event_diagnostic(event, fields)),
            )
        )
    table = (
        "<table><thead><tr><th>Event time</th><th>Route</th><th>Status</th>"
        "<th>Phase</th><th>Attempt ID</th><th>Diagnostic</th></tr></thead>"
        "<tbody>{0}</tbody></table>"
    ).format("".join(rows))
    return _page(
        "Transfer Run {0}".format(detail["run_id"]),
        '<p><a href="/">All runs</a></p>' + detail_journey(hops, hosts) + _transfer_paths(hops) +
        '<h2>Phase attempts</h2>' +
        _activity_table([(None, item) for item in reversed(detail["attempts"])], False) +
        '<h2>Lifecycle events</h2><div class="table-scroll">' + table + '</div>',
        queried_at_utc=queried_at_utc,
    )


class MonitoringApplication:
    """Request boundary that queries current database state for every call."""

    def __init__(self, database_url, scheduler_state_dir=None, scheduler_runtime_ids=(), admin_token_file=None,
                 execution_system=None, map_hosts=(), admin_password_file=None, route_groups=None):
        self.database_url = database_url
        self.scheduler_state_dir = scheduler_state_dir
        self.scheduler_runtime_ids = scheduler_runtime_ids
        self.execution_system = execution_system
        self.map_hosts = map_hosts
        self.route_groups = route_groups
        self.operator = OperatorState(scheduler_state_dir) if scheduler_state_dir is not None else None
        if admin_password_file and admin_token_file:
            raise ValueError('Configure a password verifier or a legacy administration token')
        self.admin_password = admin_password_file is not None
        self.admin_credential_file = admin_password_file or admin_token_file
        if self.admin_credential_file and (not self.operator or len(scheduler_runtime_ids) != 1):
            raise ValueError('Admin mode requires exactly one local configured runtime')

    @property
    def admin_credential(self):
        try:
            return read_credential(self.admin_credential_file, password=self.admin_password)
        except (ValueError, OSError):
            return None

    def _admin_denial(self, authorization, *, browser, local_transport):
        credential = self.admin_credential
        if credential is None:
            return 404, {}, 'Administration is disabled'
        if not local_transport and (browser or self.admin_password or authorization.lower().startswith('basic ')):
            return 403, {}, 'Open administration through an SSH tunnel or a same-host HTTPS proxy'
        if not auth_matches(credential, authorization, password=self.admin_password, browser=browser):
            return 401, {'WWW-Authenticate': ADMIN_CHALLENGE}, 'Valid administration credentials required'
        return None

    def _local_routes(self, definitions):
        return {
            route['flow_group'] or route['transfer_identifier'] for route in definitions
            if route['enabled'] and route['runtime_id'] in self.scheduler_runtime_ids
            and (self.execution_system is None or route['system'] == self.execution_system)
        }

    def operate(self, authorization, raw, *, local_transport=True):
        denial = self._admin_denial(authorization, browser=False, local_transport=local_transport)
        if denial:
            status, extra_headers, message = denial
            _, headers, body = _json_response({'error': message}, status=status)
            return status, headers | extra_headers, body
        definitions = query_route_definitions(self.database_url)
        runs = query_run_summaries(self.database_url, native_runtime_ids=self.scheduler_runtime_ids)
        issues = {run['issue_id'] for run in runs if run['issue_id'] and 'failed' in run['state']}
        issues.update(attempt['attempt_id'] for run in runs for attempt in run['activity']
                      if attempt['observation'] == 'stale' and attempt['ended_at_utc'] is None)
        try:
            payload = json.loads(raw)
            if isinstance(payload, dict) and payload.get('scope') == 'acknowledged':
                scheduler = self._scheduler('', _queried_at_utc())
                issues.update(row['incident']['id'] for row in (scheduler or {}).get('routes', []) if 'incident' in row)
            result = apply_action(self.operator, self._local_routes(definitions), issues, payload)
        except (ValueError, FileNotFoundError) as exc:
            return _json_response({'error': str(exc)}, status=400)
        except OSError:
            return _json_response({'error': 'Could not write operator state'}, status=503)
        return _json_response(result)

    def _scheduler(self, query_string, queried_at_utc):
        now = datetime.fromisoformat(queried_at_utc.replace('Z', '+00:00'))
        status = read_scheduler_status(self.scheduler_state_dir, self.scheduler_runtime_ids, now)
        if not status or 'runtime_id' not in status:
            return status
        query = parse_qs(query_string)
        if query.get('runtime_id') and status['runtime_id'] not in query['runtime_id']:
            return None
        if query.get('system') and self.execution_system and self.execution_system not in query['system']:
            return None
        identifiers = query.get('transfer_identifier', [])
        search = query.get('q', [''])[-1].strip().casefold()
        status['routes'] = [
            row for row in status['routes']
            if (not identifiers or row['transfer_identifier'] in identifiers)
            and (not search or search in row['transfer_identifier'].casefold()
                 or search in status['runtime_id'].casefold())
        ]
        if status['routes']:
            activity = query_route_activity(self.database_url, status['runtime_id'], self.execution_system)
            annotate_routes(status, activity, now)
        return status

    def respond(self, path, query_string="", authorization='', *, local_transport=True):
        """Return an HTTP-style status, headers, and text response body."""
        queried_at_utc = _queried_at_utc()
        filters = _query_filters(query_string)
        heartbeat_filters = {key: values for key, values in filters.items()
                             if key in ('runtime_ids', 'systems', 'transfer_identifiers')}
        if path == '/api/heartbeats':
            return _json_response({'queried_at_utc': queried_at_utc,
                                   'heartbeats': query_route_heartbeats(self.database_url, latest=False, **heartbeat_filters)})
        if path == "/api/scheduler":
            return _json_response({"queried_at_utc": queried_at_utc,
                                   "scheduler": self._scheduler(query_string, queried_at_utc)})
        if path == "/api/runs":
            runs = query_run_summaries(
                self.database_url,
                native_runtime_ids=self.scheduler_runtime_ids,
                **filters
            )
            result = {"queried_at_utc": queried_at_utc, "runs": runs}
            scheduler = self._scheduler(query_string, queried_at_utc)
            if scheduler is not None:
                result["scheduler"] = scheduler
            return _json_response(result)
        if path.startswith("/api/runs/"):
            run_id = unquote(path[len("/api/runs/") :])
            detail = query_run_detail(self.database_url, run_id)
            if detail is None:
                return _json_response({"error": "Transfer Run not found"}, status=404)
            return _json_response(detail)
        if path.startswith("/runs/"):
            run_id = unquote(path[len("/runs/") :])
            detail = query_run_detail(self.database_url, run_id)
            if detail is None:
                return (
                    404,
                    {"Content-Type": "text/html; charset=utf-8"},
                    _page(
                        "Transfer Run not found",
                        "<p>No matching event history.</p>",
                        queried_at_utc=queried_at_utc,
                    ),
                )
            return (
                200,
                {"Content-Type": "text/html; charset=utf-8"},
                _render_detail(detail, queried_at_utc=queried_at_utc, hosts=self.map_hosts),
            )
        if path == '/admin':
            denial = self._admin_denial(authorization, browser=True, local_transport=local_transport)
            if denial:
                status, extra_headers, message = denial
                return status, {'Content-Type': 'text/plain; charset=utf-8'} | extra_headers, message
        if path in ('/', '/admin'):
            admin = path == '/admin'
            now = datetime.now(timezone.utc)
            runs = query_run_summaries(
                self.database_url,
                native_runtime_ids=self.scheduler_runtime_ids,
                now=now,
                include_dashboard=True,
                **{key: values for key, values in filters.items() if key != 'tags'},
            )
            all_definitions = query_route_definitions(self.database_url)
            definitions = [route for route in all_definitions
                           if (not filters.get('systems') or route['system'] in filters['systems'])
                           and (not filters.get('runtime_ids') or route['runtime_id'] in filters['runtime_ids'])]
            return (
                200,
                {"Content-Type": "text/html; charset=utf-8"},
                _render_runs(
                    runs,
                    query_string=query_string,
                    show_without_directory=_show_without_directory(query_string),
                    scheduler=self._scheduler(query_string, queried_at_utc),
                    queried_at_utc=queried_at_utc,
                    definitions=definitions,
                    operator=self.operator.read() if self.operator else None,
                    admin=admin,
                    admin_available=bool(self.admin_credential),
                    routes=self._local_routes(all_definitions),
                    local_runtime_ids=self.scheduler_runtime_ids,
                    local_system=self.execution_system,
                    map_hosts=self.map_hosts,
                    heartbeats=query_route_heartbeats(self.database_url, **heartbeat_filters),
                    now=now,
                    route_groups=self.route_groups,
                ),
            )
        return _json_response({"error": "Not found"}, status=404)


class SpoolIngestion:
    """Poll explicit event sources independently of HTTP page requests."""

    def __init__(self, database_url, spools, interval=60):
        if not math.isfinite(interval) or interval <= 0:
            raise ValueError("ingest_interval must be finite and positive")
        self.database_url = database_url
        self.spools = tuple(spools)
        self.interval = interval
        self.next_poll = 0

    def poll(self, startup=False):
        now = time.monotonic()
        if not startup and now < self.next_poll:
            return
        for path in self.spools:
            try:
                result = ingest_event_spool(self.database_url, path)
                for warning in result.warnings:
                    logging.warning("%s: %s", path, warning)
            except FileNotFoundError:
                logging.warning("Monitoring event spool does not exist yet: %s", path)
            except Exception:
                if startup:
                    raise
                logging.exception("Monitoring ingestion failed for %s; will retry", path)
        self.next_poll = time.monotonic() + self.interval


def serve_monitoring(database_url, host="127.0.0.1", port=8080,
                     spools=(), ingest_interval=60, scheduler_state_dir=None, scheduler_runtime_ids=(),
                     admin_token_file=None, execution_system=None, map_hosts=(), admin_password_file=None,
                     route_groups=None):
    """Serve live monitoring pages until interrupted."""
    ingestor = SpoolIngestion(database_url, spools, ingest_interval)
    ingestor.poll(startup=True)
    application = MonitoringApplication(database_url, scheduler_state_dir, scheduler_runtime_ids,
                                        admin_token_file, execution_system, map_hosts, admin_password_file, route_groups)

    class RequestHandler(BaseHTTPRequestHandler):
        def local_transport(self):
            address = ip_address(self.client_address[0])
            return (getattr(address, 'ipv4_mapped', None) or address).is_loopback

        def do_GET(self):
            request = urlsplit(self.path)
            self.respond(application.respond(
                request.path,
                request.query,
                authorization=self.headers.get('Authorization', ''), local_transport=self.local_transport(),
            ))

        def do_POST(self):
            if urlsplit(self.path).path != '/api/admin':
                self.respond(_json_response({'error': 'Not found'}, status=404))
                return
            length = self.headers.get('Content-Length', '')
            if (self.headers.get_content_type() != 'application/json' or
                    not length.isascii() or not length.isdecimal() or len(length) > 5 or int(length) > 4096):
                self.respond(_json_response({'error': 'Expected a small JSON request body'}, status=400))
                return
            self.respond(application.operate(self.headers.get('Authorization', ''), self.rfile.read(int(length)),
                                             local_transport=self.local_transport()))

        def respond(self, response):
            status, headers, body = response
            body_bytes = body.encode("utf-8")
            self.send_response(status)
            for name, value in headers.items():
                self.send_header(name, value)
            self.send_header("Cache-Control", "no-store")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header("X-Frame-Options", "DENY")
            self.send_header("Content-Length", str(len(body_bytes)))
            self.end_headers()
            self.wfile.write(body_bytes)

    class MonitoringServer(ThreadingHTTPServer):
        def service_actions(self):
            ingestor.poll()

    server = MonitoringServer((host, port), RequestHandler)
    try:
        server.serve_forever()
    finally:
        server.server_close()
