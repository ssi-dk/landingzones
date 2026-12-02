#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""Operator-oriented CLI entrypoint for Landing Zones."""

import argparse
import os
import subprocess
import sys

from landingzones import __version__
from landingzones.config import config
from landingzones import check_deployment_readiness as cdr
from landingzones import generate_cron_files as gcf
from landingzones import monitoring
from landingzones import monitoring_service
from landingzones import plot_transfer_status as pts
from landingzones import transfer_catalog
from landingzones import validate_separation as vsep


def append_option(argv, flag, value):
    """Append a CLI flag/value pair when the value is present."""
    if value is None:
        return
    argv.extend([flag, str(value)])


def normalize_exit_code(result):
    """Normalize handler return values for console-script exit semantics."""
    if isinstance(result, bool):
        return 0 if result else 1
    if result is None:
        return 0
    return result


def resolve_cli_config(args):
    """Resolve the effective config path, preferring subcommand override over global."""
    # Keep the two options on distinct argparse destinations.  Several
    # subparsers define --config as well, and using the generic ``config``
    # destination makes it easy for a subparser default to hide the global
    # value when the option is placed before the subcommand.
    subcommand_config = getattr(args, 'subcommand_config', None)
    global_config = getattr(args, 'global_config', None)
    return subcommand_config or global_config


def effective_runtime_ids(args):
    """Return runtime IDs from root-level and subcommand-level CLI options."""
    values = []
    for attr in ('global_runtime_id', 'runtime_id'):
        for runtime_id in getattr(args, attr, None) or []:
            value = str(runtime_id).strip()
            if value and value not in values:
                values.append(value)
    return values


def append_runtime_options(argv, runtime_ids):
    """Append repeatable runtime_id filters."""
    for runtime_id in runtime_ids or []:
        append_option(argv, '--runtime-id', runtime_id)


def build_cli_parser():
    """Build the top-level operator CLI parser."""
    parser = argparse.ArgumentParser(
        prog='landingzones',
        description=(
            'Landing Zones operator CLI. If --config is omitted, the CLI uses '
            'defaults and auto-detects ./config.yaml or ./config/config.yaml when present.'
        ),
    )
    parser.add_argument(
        '--config', '-c',
        dest='global_config',
        default=None,
        help='Optional config.yaml path. When omitted, landingzones auto-detects ./config.yaml or ./config/config.yaml when present.',
    )
    parser.add_argument(
        '--runtime-id',
        dest='global_runtime_id',
        action='append',
        default=None,
        help='Exact runtime_id to use for every command in this invocation. May be passed multiple times.',
    )
    parser.add_argument(
        '--version',
        action='version',
        version='landingzones {0}'.format(__version__),
    )
    subparsers = parser.add_subparsers(dest='command', required=True)

    build_parser = subparsers.add_parser(
        'build',
        help='Generate cron files, transfer scripts, and validation wrappers',
    )
    build_parser.add_argument('--config', '-c', dest='subcommand_config', default=None)
    build_parser.add_argument('--transfers', '-t', default=None)
    build_parser.add_argument('--output-dir', '-o', default=None)
    build_parser.add_argument('--log-dir', '-l', default=None)
    build_parser.add_argument('--scripts-dir', '-s', default=None)
    build_parser.add_argument('--validation-scripts-dir', default=None)
    build_parser.add_argument('--runtime-id', action='append', default=None)
    build_parser.set_defaults(handler=handle_build)

    validate_parser = subparsers.add_parser(
        'validate',
        help='Validate deployment readiness, a hop, or an integration run',
    )
    validate_subparsers = validate_parser.add_subparsers(
        dest='validate_command',
        required=True,
    )

    validate_deployment_parser = validate_subparsers.add_parser(
        'deployment',
        help='Run deployment readiness checks',
    )
    validate_deployment_parser.add_argument('--config', '-c', dest='subcommand_config', default=None)
    validate_deployment_parser.add_argument('--transfers', '-t', default=None)
    validate_deployment_parser.add_argument('--validation-scripts-dir', default=None)
    validate_deployment_parser.add_argument('--runtime-id', action='append', default=None)
    validate_deployment_parser.set_defaults(handler=handle_validate_deployment)

    validate_integration_parser = validate_subparsers.add_parser(
        'integration',
        help='Seed toy data and execute the configured transfer chain',
    )
    validate_integration_parser.add_argument('--config', '-c', dest='subcommand_config', default=None)
    validate_integration_parser.add_argument('--transfers', '-t', default=None)
    validate_integration_parser.add_argument('--validation-scripts-dir', default=None)
    validate_integration_parser.add_argument('--runtime-id', action='append', default=None)
    validate_integration_parser.add_argument(
        '--slow',
        action='store_true',
        help='Print each completed integration step and wait for Enter before continuing',
    )
    validate_integration_parser.set_defaults(handler=handle_validate_integration)

    validate_hop_parser = validate_subparsers.add_parser(
        'hop',
        help='Run a generated per-flow hop validation wrapper',
    )
    validate_hop_parser.add_argument('--config', '-c', dest='subcommand_config', default=None)
    validate_hop_parser.add_argument('--validation-scripts-dir', default=None)
    validate_hop_parser.add_argument('--runtime-id', action='append', default=None)
    validate_hop_parser.add_argument('flow_group')
    validate_hop_parser.set_defaults(handler=handle_validate_hop)

    validate_separation_parser = validate_subparsers.add_parser(
        'separation',
        help='Check whether tagged transfers collide with other enabled flows',
    )
    validate_separation_parser.add_argument('--config', '-c', dest='subcommand_config', default=None)
    validate_separation_parser.add_argument('--transfers', '-t', default=None)
    validate_separation_parser.add_argument('--runtime-id', action='append', default=None)
    validate_separation_parser.add_argument(
        '--tag',
        action='append',
        default=[],
    )
    validate_separation_parser.set_defaults(handler=handle_validate_separation)

    validate_chain_parser = validate_subparsers.add_parser(
        'chain',
        help='Run separation, deployment, integration, and reporting in order',
    )
    validate_chain_parser.add_argument('--config', '-c', dest='subcommand_config', default=None)
    validate_chain_parser.add_argument('--transfers', '-t', default=None)
    validate_chain_parser.add_argument('--validation-scripts-dir', default=None)
    validate_chain_parser.add_argument(
        '--slow',
        action='store_true',
        help='Pass slow mode through to the integration step',
    )
    validate_chain_parser.add_argument(
        '--tag',
        action='append',
        default=[],
    )
    validate_chain_parser.add_argument('--report-input', default=None)
    validate_chain_parser.add_argument('--report-output', default=None)
    validate_chain_parser.add_argument('--system', default=None)
    validate_chain_parser.add_argument('--runtime-id', action='append', default=None)
    validate_chain_parser.add_argument('--warning-hours', type=float, default=None)
    validate_chain_parser.add_argument('--max-runs', type=int, default=None)
    validate_chain_parser.add_argument('--title', default=None)
    validate_chain_parser.set_defaults(handler=handle_validate_chain)

    deploy_parser = subparsers.add_parser(
        'deploy',
        help='Perform operator deployment actions',
    )
    deploy_subparsers = deploy_parser.add_subparsers(
        dest='deploy_command',
        required=True,
    )

    deploy_cron_parser = deploy_subparsers.add_parser(
        'cron',
        help='Prompt to deploy cron files for the current system/user',
    )
    deploy_cron_parser.add_argument('--config', '-c', dest='subcommand_config', default=None)
    deploy_cron_parser.add_argument('--transfers', '-t', default=None)
    deploy_cron_parser.add_argument('--validation-scripts-dir', default=None)
    deploy_cron_parser.add_argument('--runtime-id', action='append', default=None)
    deploy_cron_parser.add_argument(
        '--cron-scope',
        choices=['execution-context', 'expected', 'replace-selected', 'selected', 'staged'],
        default=None,
        help=(
            'Cron fragment activation scope: execution-context, expected, '
            'replace-selected, or staged'
        ),
    )
    deploy_cron_parser.add_argument(
        '--exclude-cron-fragment',
        action='append',
        default=None,
        help='Exact staged cron filename to omit from active cron; repeatable',
    )
    deploy_cron_parser.add_argument(
        '--confirm-cron-activation',
        action='store_true',
        help='Allow non-interactive cron activation after previewing the selected scope',
    )
    deploy_cron_parser.set_defaults(handler=handle_deploy_cron)

    report_parser = subparsers.add_parser(
        'report',
        help='Generate reporting outputs',
    )
    report_subparsers = report_parser.add_subparsers(
        dest='report_command',
        required=True,
    )

    report_transfers_parser = report_subparsers.add_parser(
        'transfers',
        help='Generate a transfer health dashboard from a shared TSV log',
    )
    report_transfers_parser.add_argument(
        'input',
        nargs='?',
        default=None,
        help='Optional path to the transfer TSV report input; defaults to report_transfer_log_file from config',
    )
    report_transfers_parser.add_argument('--output', '-o', default=None)
    report_transfers_parser.add_argument('--config', '-c', dest='subcommand_config', default=None)
    report_transfers_parser.add_argument('--transfers-file', '-t', default=None)
    report_transfers_parser.add_argument('--system', default=None)
    report_transfers_parser.add_argument('--runtime-id', action='append', default=None)
    report_transfers_parser.add_argument('--warning-hours', type=float, default=None)
    report_transfers_parser.add_argument('--max-runs', type=int, default=None)
    report_transfers_parser.add_argument('--title', default=None)
    report_transfers_parser.add_argument(
        '--tag',
        action='append',
        default=[],
    )
    report_transfers_parser.set_defaults(handler=handle_report_transfers)

    monitor_parser = subparsers.add_parser(
        'monitor',
        help='Ingest Transfer Events and serve live database-backed monitoring',
    )
    monitor_subparsers = monitor_parser.add_subparsers(
        dest='monitor_command',
        required=True,
    )

    monitor_ingest_parser = monitor_subparsers.add_parser(
        'ingest',
        help='Ingest one or more schema-version-1 Event Spools',
    )
    monitor_ingest_parser.add_argument('spools', nargs='+')
    monitor_ingest_parser.add_argument('--database-url', default=None)
    monitor_ingest_parser.add_argument('--spool-id', default=None)
    monitor_ingest_parser.add_argument('--config', '-c', dest='subcommand_config', default=None)
    monitor_ingest_parser.set_defaults(handler=handle_monitor_ingest)

    monitor_sync_parser = monitor_subparsers.add_parser(
        'sync-definitions',
        help='Synchronize current Transfer Definitions into monitoring',
    )
    monitor_sync_parser.add_argument('--database-url', default=None)
    monitor_sync_parser.add_argument('--config', '-c', dest='subcommand_config', default=None)
    monitor_sync_parser.add_argument('--transfers', '-t', default=None)
    monitor_sync_parser.add_argument('--runtime-id', action='append', default=None)
    monitor_sync_parser.set_defaults(handler=handle_monitor_sync_definitions)

    monitor_serve_parser = monitor_subparsers.add_parser(
        'serve',
        help='Serve live HTML and JSON monitoring views',
    )
    monitor_serve_parser.add_argument('--database-url', default=None)
    monitor_serve_parser.add_argument('--config', '-c', dest='subcommand_config', default=None)
    monitor_serve_parser.add_argument('--transfers', '-t', default=None)
    monitor_serve_parser.add_argument('--runtime-id', action='append', default=None)
    monitor_serve_parser.add_argument('--host', default=None)
    monitor_serve_parser.add_argument('--port', type=int, default=None)
    monitor_serve_parser.set_defaults(handler=handle_monitor_serve)

    transfer_parser = subparsers.add_parser('transfer', help='Execute and inspect Python-owned delivery requests')
    actions = transfer_parser.add_subparsers(dest='transfer_action', required=True)
    credentials_command = actions.add_parser(
        'validate-credentials',
        help='Check configured runtime credentials and endpoint access without transferring files',
    )
    credentials_command.add_argument('--config', '-c', dest='subcommand_config', default=None)
    credentials_command.add_argument('--connection', help='Check only this configured connection')
    credentials_command.set_defaults(handler=handle_validate_credentials)
    for action in ('preflight', 'run', 'status', 'resume', 'discover', 'reconcile'):
        command = actions.add_parser(action)
        command.add_argument('--config', '-c', dest='subcommand_config', default=None)
        if action in ('preflight', 'run'):
            command.add_argument('--request', required=True, help='JSON delivery request')
        elif action == 'discover':
            command.add_argument('--connection', required=True)
        else:
            command.add_argument('request_id')
        if action == 'resume':
            command.add_argument('--retry-parked', action='store_true', help='Grant a new bounded retry budget')
        if action == 'reconcile':
            command.add_argument('--receipt', required=True, help='ENA XML receipt obtained independently')
            command.add_argument('--environment', required=True, choices=('test', 'production'),
                                 help='Service from which the receipt was obtained')
        command.set_defaults(handler=handle_transfer)
    return parser


def discover_validation_wrappers(validation_scripts_dir):
    """Discover generated validation wrapper scripts by sanitized flow group."""
    wrappers = {}
    if not os.path.isdir(validation_scripts_dir):
        return wrappers
    prefix = gcf.validation_wrapper_file_prefix()
    for entry in sorted(os.listdir(validation_scripts_dir)):
        if not entry.startswith(prefix) or not entry.endswith('.sh'):
            continue
        flow_key = entry[len(prefix):-3]
        wrappers[flow_key] = os.path.join(validation_scripts_dir, entry)
    return wrappers


def handle_build(args, extra_args):
    """Route `landingzones build` to the generator implementation."""
    if extra_args:
        raise SystemExit("unrecognized arguments: {0}".format(' '.join(extra_args)))
    argv = []
    append_option(argv, '--config', resolve_cli_config(args))
    append_option(argv, '--transfers', args.transfers)
    append_option(argv, '--output-dir', args.output_dir)
    append_option(argv, '--log-dir', args.log_dir)
    append_option(argv, '--scripts-dir', args.scripts_dir)
    append_option(argv, '--validation-scripts-dir', args.validation_scripts_dir)
    append_runtime_options(argv, effective_runtime_ids(args))
    return normalize_exit_code(gcf.main(argv))


def handle_validate_deployment(args, extra_args):
    """Route `landingzones validate deployment` to readiness checks."""
    if extra_args:
        raise SystemExit("unrecognized arguments: {0}".format(' '.join(extra_args)))
    argv = []
    append_option(argv, '--config', resolve_cli_config(args))
    append_option(argv, '--transfers', args.transfers)
    append_option(argv, '--validation-scripts-dir', args.validation_scripts_dir)
    append_runtime_options(argv, effective_runtime_ids(args))
    return normalize_exit_code(cdr.main(argv))


def handle_validate_integration(args, extra_args):
    """Route `landingzones validate integration` to test-with-data checks."""
    if extra_args:
        raise SystemExit("unrecognized arguments: {0}".format(' '.join(extra_args)))
    argv = []
    append_option(argv, '--config', resolve_cli_config(args))
    append_option(argv, '--transfers', args.transfers)
    append_option(argv, '--validation-scripts-dir', args.validation_scripts_dir)
    append_runtime_options(argv, effective_runtime_ids(args))
    if args.slow:
        argv.append('--slow')
    argv.append('--test-with-data')
    return normalize_exit_code(cdr.main(argv))


def handle_validate_hop(args, extra_args):
    """Execute a generated validation wrapper discovered from config."""
    config.load_config(
        config_file=resolve_cli_config(args),
        validation_scripts_dir=args.validation_scripts_dir,
        runtime_ids=effective_runtime_ids(args) or None,
    )
    wrappers = discover_validation_wrappers(config.validation_scripts_dir)
    flow_key = gcf.sanitize_identifier(args.flow_group)
    wrapper_path = wrappers.get(flow_key)
    if wrapper_path is None:
        available = ', '.join(sorted(wrappers)) or '(none)'
        print(
            "Unknown flow_group '{0}'. Available validation flows: {1}".format(
                args.flow_group, available
            ),
            file=sys.stderr,
        )
        return 1

    wrapper_args = list(extra_args)
    if wrapper_args and wrapper_args[0] == '--':
        wrapper_args = wrapper_args[1:]
    action = 'run'
    if wrapper_args and wrapper_args[0] in ('preflight', 'run'):
        action = wrapper_args.pop(0)
    command = [wrapper_path, action] + wrapper_args
    return subprocess.call(command)


def handle_deploy_cron(args, extra_args):
    """Route `landingzones deploy cron` to the interactive cron deployment."""
    if extra_args:
        raise SystemExit("unrecognized arguments: {0}".format(' '.join(extra_args)))
    argv = []
    append_option(argv, '--config', resolve_cli_config(args))
    append_option(argv, '--transfers', args.transfers)
    append_option(argv, '--validation-scripts-dir', args.validation_scripts_dir)
    append_runtime_options(argv, effective_runtime_ids(args))
    append_option(argv, '--cron-scope', args.cron_scope)
    for filename in args.exclude_cron_fragment or []:
        append_option(argv, '--exclude-cron-fragment', filename)
    if args.confirm_cron_activation:
        argv.append('--confirm-cron-activation')
    argv.append('--deploy-cron')
    return normalize_exit_code(cdr.main(argv))


def handle_validate_separation(args, extra_args):
    """Route `landingzones validate separation` to the tag collision checker."""
    if extra_args:
        raise SystemExit("unrecognized arguments: {0}".format(' '.join(extra_args)))
    argv = []
    append_option(argv, '--config', resolve_cli_config(args))
    append_option(argv, '--transfers', args.transfers)
    append_runtime_options(argv, effective_runtime_ids(args))
    for tag in args.tag:
        append_option(argv, '--tag', tag)
    return normalize_exit_code(vsep.main(argv))


def handle_validate_chain(args, extra_args):
    """Run separation, deployment, integration, and reporting in order."""
    if extra_args:
        raise SystemExit("unrecognized arguments: {0}".format(' '.join(extra_args)))

    config_path = resolve_cli_config(args)
    runtime_ids = effective_runtime_ids(args)

    separation_argv = []
    append_option(separation_argv, '--config', config_path)
    append_option(separation_argv, '--transfers', args.transfers)
    append_runtime_options(separation_argv, runtime_ids)
    for tag in args.tag:
        append_option(separation_argv, '--tag', tag)
    rc = normalize_exit_code(vsep.main(separation_argv))
    if rc != 0:
        return rc

    deployment_argv = []
    append_option(deployment_argv, '--config', config_path)
    append_option(deployment_argv, '--transfers', args.transfers)
    append_option(
        deployment_argv,
        '--validation-scripts-dir',
        args.validation_scripts_dir,
    )
    append_runtime_options(deployment_argv, runtime_ids)
    rc = normalize_exit_code(cdr.main(deployment_argv))
    if rc != 0:
        return rc

    integration_argv = []
    append_option(integration_argv, '--config', config_path)
    append_option(integration_argv, '--transfers', args.transfers)
    append_option(
        integration_argv,
        '--validation-scripts-dir',
        args.validation_scripts_dir,
    )
    append_runtime_options(integration_argv, runtime_ids)
    if args.slow:
        integration_argv.append('--slow')
    integration_argv.append('--test-with-data')
    rc = normalize_exit_code(cdr.main(integration_argv))
    if rc != 0:
        return rc

    report_argv = []
    if args.report_input:
        report_argv.append(args.report_input)
    append_option(report_argv, '--output', args.report_output)
    append_option(report_argv, '--config', config_path)
    append_option(report_argv, '--transfers-file', args.transfers)
    append_option(report_argv, '--system', args.system)
    append_runtime_options(report_argv, runtime_ids)
    if args.warning_hours is not None:
        append_option(report_argv, '--warning-hours', args.warning_hours)
    if args.max_runs is not None:
        append_option(report_argv, '--max-runs', args.max_runs)
    append_option(report_argv, '--title', args.title)
    for tag in args.tag:
        append_option(report_argv, '--tag', tag)
    rc = normalize_exit_code(pts.main(report_argv))
    if rc == getattr(pts, 'REPORT_SKIPPED_EXIT_CODE', 2):
        print("Validation chain completed; report generation was skipped.")
        return 0
    return rc


def handle_report_transfers(args, extra_args):
    """Route `landingzones report transfers` to dashboard generation."""
    if extra_args:
        raise SystemExit("unrecognized arguments: {0}".format(' '.join(extra_args)))
    argv = []
    if args.input:
        argv.append(args.input)
    append_option(argv, '--output', args.output)
    append_option(argv, '--config', resolve_cli_config(args))
    append_option(argv, '--transfers-file', args.transfers_file)
    append_option(argv, '--system', args.system)
    append_runtime_options(argv, effective_runtime_ids(args))
    if args.warning_hours is not None:
        append_option(argv, '--warning-hours', args.warning_hours)
    if args.max_runs is not None:
        append_option(argv, '--max-runs', args.max_runs)
    append_option(argv, '--title', args.title)
    for tag in args.tag:
        append_option(argv, '--tag', tag)
    return normalize_exit_code(pts.main(argv))


def _monitor_database_url(args):
    config.load_config(config_file=resolve_cli_config(args))
    return args.database_url or config.monitoring_database_url


def handle_monitor_ingest(args, extra_args):
    """Ingest configured Event Spools without coupling transfer execution to SQL."""
    if extra_args:
        raise SystemExit("unrecognized arguments: {0}".format(' '.join(extra_args)))
    if args.spool_id and len(args.spools) != 1:
        raise SystemExit("--spool-id may be used only when ingesting one Event Spool")
    database_url = _monitor_database_url(args)
    for spool_path in args.spools:
        result = monitoring.ingest_event_spool(
            database_url,
            spool_path,
            spool_id=args.spool_id,
        )
        print(
            "{0}: inserted={1} duplicates={2} skipped={3} checkpoint={4} "
            "deferred_bytes={5}".format(
                spool_path,
                result.inserted,
                result.duplicates,
                getattr(result, "skipped", 0),
                result.checkpoint_offset,
                result.deferred_bytes,
            )
        )
        for warning in getattr(result, "warnings", ()):
            print("{0}: warning: {1}".format(spool_path, warning), file=sys.stderr)
    return 0


def handle_monitor_sync_definitions(args, extra_args):
    """Synchronize current reporting-mode Transfer Definitions."""
    if extra_args:
        raise SystemExit("unrecognized arguments: {0}".format(' '.join(extra_args)))
    database_url = _monitor_database_url(args)
    synchronized = _sync_monitoring_definitions(database_url, args)
    print("Synchronized {0} Transfer Definitions.".format(synchronized))
    return 0


def _sync_monitoring_definitions(database_url, args):
    """Load current configuration and upsert its Transfer Definitions."""
    runtime_ids = effective_runtime_ids(args) or config.runtime_ids or None
    definitions = transfer_catalog.load_monitoring_transfer_definitions(
        config_file=resolve_cli_config(args),
        transfers_file=args.transfers,
        runtime_ids=runtime_ids,
    )
    scope = {'scope_system': config.monitoring_execution_system} if config.monitoring_execution_system else {}
    synchronized = monitoring.sync_transfer_definitions(
        database_url,
        definitions,
        scope_runtime_ids=runtime_ids,
        **scope,
    )
    return synchronized


def handle_monitor_serve(args, extra_args):
    """Run the live database-backed monitoring service."""
    if extra_args:
        raise SystemExit("unrecognized arguments: {0}".format(' '.join(extra_args)))
    database_url = _monitor_database_url(args)
    synchronized = _sync_monitoring_definitions(database_url, args)
    host = args.host if args.host is not None else config.monitoring_host
    port = args.port if args.port is not None else config.monitoring_port
    print(
        "Synchronized {0} Transfer Definitions; serving Landing Zones monitoring "
        "on http://{1}:{2}".format(
            synchronized,
            host,
            port,
        )
    )
    ingestion = {}
    if config.monitoring_spools:
        ingestion = {
            "spools": config.monitoring_spools,
            "ingest_interval": config.monitoring_ingest_interval,
        }
    if config.monitoring_scheduler_state_dir is not None:
        ingestion['scheduler_state_dir'] = config.monitoring_scheduler_state_dir
        ingestion['scheduler_runtime_ids'] = effective_runtime_ids(args) or config.runtime_ids
        ingestion['execution_system'] = config.monitoring_execution_system
    if config.monitoring_admin_token_file is not None:
        ingestion['admin_token_file'] = config.monitoring_admin_token_file
    if config.monitoring_admin_password_file is not None:
        ingestion['admin_password_file'] = config.monitoring_admin_password_file
    map_hosts = config.monitoring_map_hosts
    if map_hosts:
        ingestion['map_hosts'] = map_hosts
    if route_groups := config.monitoring_route_groups:
        ingestion['route_groups'] = route_groups
    monitoring_service.serve_monitoring(
        database_url,
        host=host,
        port=port,
        **ingestion,
    )
    return 0


def handle_validate_credentials(args, extra_args):
    from datetime import datetime, timezone
    import json
    import pwd
    import socket
    from landingzones.execution.credential_validation import validate_credentials
    if extra_args:
        raise SystemExit('unrecognized arguments: ' + ' '.join(extra_args))
    if effective_runtime_ids(args):
        raise SystemExit('Python execution uses explicit runtime_ids from its config')
    path = resolve_cli_config(args)
    if not path:
        raise SystemExit('Credential validation requires --config')
    try:
        result = validate_credentials(path, connection=args.connection)
    except (ValueError, KeyError, OSError, TypeError) as exc:
        # Configuration or library exceptions can contain secrets. Endpoint
        # failures are reported individually by the validator with fixed messages.
        result = {'status': 'failed', 'connections': [], 'runtime_ids': [],
                  'checked_at': datetime.now(timezone.utc).isoformat(),
                  'execution_context': {'system': socket.gethostname(),
                                        'user': pwd.getpwuid(os.geteuid()).pw_name},
                  'error': {'code': 'configuration_error', 'type': type(exc).__name__,
                            'message': 'Cannot validate the runtime configuration; check its schema, context and selected connections.'}}
        print(json.dumps(result, indent=2, sort_keys=True))
        return 2
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0 if result['status'] == 'passed' else 1


def handle_transfer(args, extra_args):
    import json
    from landingzones.execution.engine import Executor
    from landingzones.execution.storage import TransferBusy
    if extra_args:
        raise SystemExit('unrecognized arguments: ' + ' '.join(extra_args))
    if effective_runtime_ids(args):
        raise SystemExit('Python execution uses explicit runtime_ids from its config')
    path = resolve_cli_config(args)
    if not path:
        raise SystemExit('Python execution requires --config')
    try:
        executor = Executor(path)
        if args.transfer_action in ('run', 'preflight'):
            with open(args.request) as handle:
                request = json.load(handle)
            result = executor.preflight(request) if args.transfer_action == 'preflight' else executor.submit(request)
        elif args.transfer_action == 'discover':
            result = executor.discover(args.connection)
        elif args.transfer_action == 'status':
            result = executor.status(args.request_id)
        elif args.transfer_action == 'reconcile':
            result = executor.reconcile(args.request_id, args.receipt, args.environment)
        else:
            result = executor.resume(args.request_id, args.retry_parked)
        print(json.dumps(result, indent=2, sort_keys=True))
        if args.transfer_action == 'discover' and result['status'] == 'deferred':
            return 75
        return 0 if args.transfer_action in ('preflight', 'status') or result['status'] == 'completed' else 1
    except TransferBusy as exc:
        print(str(exc), file=sys.stderr)
        return 75
    except (ValueError, KeyError, OSError) as exc:
        print('Transfer rejected: ' + str(exc), file=sys.stderr)
        return 2


def main(argv=None):
    """Run the operator-oriented top-level CLI."""
    parser = build_cli_parser()
    args, extra_args = parser.parse_known_args(argv)
    return args.handler(args, extra_args)


if __name__ == '__main__':
    raise SystemExit(main())
