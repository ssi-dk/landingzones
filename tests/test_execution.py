"""Independent-center identity, retention and consumer handoff contracts."""
from base64 import b64encode
import csv
import errno
import grp
import json
import os
from pathlib import Path
import pwd
import shutil
import socket
import stat
import subprocess
import tarfile

import pytest
import yaml

from landingzones.execution.engine import Executor, _matches_receipt
from landingzones.execution.adapters import LocalAdapter
from landingzones.execution import adapters, source as source_module
from landingzones.execution.payload_archive import ARCHIVE
from landingzones.execution import route_heartbeat, ssh_filesystem
from landingzones.execution.package import ARCHIVED_LABEL, HOLD_MARKER, LABEL, admit
from landingzones.execution.storage import TransferBusy
from landingzones.execution.storage import StateStore
from landingzones.monitoring import ingest_event_spool, query_route_heartbeats, query_run_detail, query_run_summaries, sync_transfer_definitions
from landingzones.monitoring_service import MonitoringApplication
from landingzones.transfer_definitions import TransferDefinition


@pytest.fixture
def setup(tmp_path):
    root = tmp_path.resolve()
    source = root / 'input'
    source.mkdir()
    payload = source / 'run-123'
    payload.mkdir()
    (payload / '.ready').touch()
    (payload / 'data.txt').write_text('accepted data')
    (payload / 'empty.txt').touch()
    (payload / 'empty-directory').mkdir()
    (root / 'a').mkdir()
    (root / 'b').mkdir()
    rows = [dict(identifiers='a', enabled='TRUE', executor='python', runtime_id='test',
                 system=socket.gethostname(), users=pwd.getpwuid(os.geteuid()).pw_name,
                 flow_group='a', step_order='1', source=str(source), destination=str(root / 'a'),
                 adapter='local', operation='copy', verification='checksum', max_attempts='3',
                 readiness_policy='producer_marker', admission_policy='strict')]
    table = root / 'transfers.tsv'
    def write():
        with table.open('w') as handle:
            writer = csv.DictWriter(handle, fieldnames=list(rows[0]), delimiter='\t')
            writer.writeheader()
            writer.writerows(rows)
    write()
    config = root / 'config.yaml'
    config.write_text(yaml.safe_dump(dict(execution_schema_version=1, transfers_file=str(table),
        state_dir=str(root / 'state'), event_spool=str(root / 'events.tsv'), runtime_ids=['test'],
        execution_context=dict(system=socket.gethostname(), user=pwd.getpwuid(os.geteuid()).pw_name))))
    request = dict(idempotency_key='example', payload_name='run-123', connection='a')
    return root, payload, rows, write, config, request


def step(state):
    return state['deliveries'][0]['steps'][0]


@pytest.mark.parametrize('during_transfer', [False, True])
def test_admin_rescans_changed_source_and_preserves_warning_history(setup, monkeypatch, during_transfer):
    root, payload, rows, write, config, request = setup
    rows[0]['operation'] = 'move'
    write()
    executor = Executor(config)
    copy_payload = LocalAdapter.copy
    inspect = source_module.Source.inspect

    def update_payload():
        (payload / 'empty.txt').unlink()
        (payload / 'new.txt').write_text('finished data')

    def change_source(transport, source, target, accepted):
        copy_payload(transport, source, target, accepted)
        update_payload()

    def admit_before_change(source, name):
        contents = inspect(source, name)
        if (payload / 'empty.txt').exists():
            update_payload()
        return contents

    with monkeypatch.context() as patch:
        if during_transfer:
            patch.setattr(LocalAdapter, 'copy', change_source)
        else:
            patch.setattr(source_module.Source, 'inspect', admit_before_change)
        failed = executor.submit(request)
    original = step(failed)['attempts'][-1]
    assert original['error'] == ('Source changed during transfer' if during_transfer else 'Source changed since acceptance')
    assert failed['status'] == 'blocked'

    database = f'sqlite:///{root / "monitor.sqlite"}'
    sync_transfer_definitions(database, [TransferDefinition(
        identifier='a', system=rows[0]['system'], runtime_id='test', user=rows[0]['users'],
        source=rows[0]['source'], destination=rows[0]['destination'], is_end_point=True,
    )])
    spool = root / 'events.tsv'
    ingest_event_spool(database, spool)
    token = root / 'token'
    token.write_text('a' * 32)
    token.chmod(0o600)
    basic = 'Basic ' + b64encode(b'admin:' + b'a' * 32).decode()
    app = MonitoringApplication(database, root / 'state', ('test',), token, rows[0]['system'])
    action = json.dumps({'scope': 'requests', 'target': failed['request_id'], 'action': 'rescan'})
    assert 'Rescan and retry' in app.respond('/admin', authorization=basic)[2]
    assert 'data-control-action="rescan"' not in app.respond('/')[2]
    assert app.operate('', action)[0] == 401
    assert app.operate('Bearer ' + 'a' * 32, action)[0] == 200

    (payload / HOLD_MARKER).touch()
    assert executor.discover('a')['status'] == 'blocked'
    assert 'Package is held' in app.respond('/admin', authorization=basic)[2]
    (payload / HOLD_MARKER).unlink()
    (root / 'a' / payload.name).mkdir()
    assert executor.discover('a')['status'] == 'blocked'
    assert 'Destination conflict' in app.respond('/admin', authorization=basic)[2]
    (root / 'a' / payload.name).rmdir()
    executor.operator.change('routes', 'a', 'drain')
    assert executor.discover('a')['held'] and payload.exists()
    executor.operator.change('routes', 'a', 'resume')

    result, = executor.discover('a')['results']
    assert result['status'] == 'completed' and not payload.exists()
    assert result['run_id'] == failed['run_id'] and result['request_id'] == failed['request_id']
    assert result['payload_version'] != failed['payload_version']
    assert (root / 'a/run-123/new.txt').read_text() == 'finished data'
    assert not (root / 'a/run-123/empty.txt').exists()
    assert app.operate('Bearer ' + 'a' * 32, action)[0] == 400
    ingest_event_spool(database, spool)
    detail = query_run_detail(database, result['run_id'])
    assert any(item['attempt_id'] == original['attempt_id'] and item['status'] == 'failed'
               for item in detail['timeline'])
    warning, = [item for item in detail['attempts'] if item['attempt_id'] == original['attempt_id']]
    assert warning['status'] == 'warning'
    summary, = query_run_summaries(database)
    assert summary['state'] == 'completed' and summary['source_rescan_warning']
    assert not summary['issue_id']
    assert 'warning (originally failed)' in app.respond('/runs/' + result['run_id'])[2]


def test_copy_receipt_retains_source_and_deduplicates_other_callers(setup):
    root, payload, rows, write, config, request = setup
    executor = Executor(config)
    state = executor.submit(request)
    assert state['status'] == 'completed'
    assert payload.exists()
    assert (root / 'a/run-123/empty-directory').is_dir()
    assert not (root / 'a/run-123/.ready').exists()
    shutil.rmtree(root / 'a/run-123')  # consumer takes it
    assert executor.submit(request) == state
    assert executor.submit(dict(request, idempotency_key='another')) == state
    assert not (root / 'a/run-123').exists()
    assert executor.discover('a')['results'][0]['request_id'] == state['request_id']


def test_terminal_label_retry_and_reexport_preserve_provenance(setup, monkeypatch):
    root, payload, rows, write, config, request = setup
    rows[0]['archive_handoff_label'] = 'FALSE'
    rows.append(dict(rows[0], identifiers='terminal', flow_group='terminal', source=str(root / 'a'),
                     destination=str(root / 'b'), readiness_policy='managed_ready', archive_handoff_label='TRUE'))
    (root / 'export').mkdir()
    rows.append(dict(rows[0], identifiers='again', flow_group='again', source=str(root / 'b'),
                     destination=str(root / 'export'), readiness_policy='managed_ready'))
    write()
    settings = yaml.safe_load(config.read_text())
    settings['run_tag_rules'] = [{'tag': 'review', 'name_glob': 'run-*', 'file_exists': 'data.txt'}]
    config.write_text(yaml.safe_dump(settings))
    executor = Executor(config)
    first = executor.submit(request)
    assert (root / 'a/run-123' / LABEL).is_file()

    promote = LocalAdapter.promote
    with monkeypatch.context() as patch:
        def interrupt(adapter, relative, final):
            assert (adapter.root / relative / ARCHIVED_LABEL).is_file()
            raise OSError('Interruption after archiving')
        patch.setattr(LocalAdapter, 'promote', interrupt)
        blocked = executor.submit(dict(request, connection='terminal', idempotency_key='terminal'))
    assert blocked['status'] == 'blocked'
    assert LocalAdapter.promote is promote
    assert executor.resume(blocked['request_id'])['status'] == 'completed'
    published = root / 'b/run-123'
    assert not (published / LABEL).exists()
    assert json.loads((published / ARCHIVED_LABEL).read_text())['package_id'] == first['payload_id']

    (published / 'data.txt').write_text('updated after delivery')
    exported = executor.discover('again')['results'][0]
    assert exported['status'] == 'completed'
    assert exported['payload_id'] != first['payload_id']
    assert exported['label']['tags'] == ['review']
    assert exported['label']['source_metadata']['archived_handoff_label']['package_id'] == first['payload_id']
    assert ARCHIVED_LABEL not in exported['manifest']


def test_hold_route_and_cancel_request_before_publication(setup, monkeypatch):
    root, payload, _, _, config, request = setup
    executor = Executor(config)
    (payload / HOLD_MARKER).touch()
    assert executor.discover('a')['results'][0]['reason'] == HOLD_MARKER
    with pytest.raises(ValueError, match='held'):
        executor.submit(request)
    (payload / HOLD_MARKER).unlink()
    executor.operator.change('routes', 'a', 'drain')
    assert executor.discover('a')['held'] is True
    with pytest.raises(TransferBusy):
        executor.submit(request)
    executor.operator.change('routes', 'a', 'resume')

    copy = LocalAdapter.copy
    with monkeypatch.context() as patch:
        def cancel(adapter, source, relative, accepted):
            executor.operator.change('routes', 'a', 'cancel')
            return copy(adapter, source, relative, accepted)
        patch.setattr(LocalAdapter, 'copy', cancel)
        cancelled = executor.submit(request)
    assert cancelled['status'] == 'cancelled'
    assert payload.exists() and not (root / 'a/run-123').exists()
    executor.operator.change('routes', 'a', 'resume')
    assert executor.resume(cancelled['request_id'])['status'] == 'cancelled'
    executor.operator.change('requests', cancelled['request_id'], 'resume')
    assert executor.resume(cancelled['request_id'])['status'] == 'completed'


@pytest.mark.parametrize('directory_mode', ['', '2770', '0775', '2775'])
def test_ready_on_discovery_publishes_the_configured_group_before_handoff(setup, directory_mode):
    root, payload, rows, write, config, _ = setup
    (payload / '.ready').unlink()
    group = grp.getgrgid(os.getegid())
    rows[0].update(operation='move', readiness_policy='managed_ready', publication_group=group.gr_name,
                   publication_directory_mode=directory_mode)
    write()
    executor = Executor(config)
    result, = executor.discover('a')['results']
    assert result['status'] == 'completed'
    assert not payload.exists()
    published = root / 'a/run-123'
    assert (published / 'data.txt').read_text() == 'accepted data'
    for path in (published, *published.rglob('*')):
        assert path.stat().st_gid == group.gr_gid
        assert stat.S_IMODE(path.stat().st_mode) == (int(directory_mode or '0770', 8) if path.is_dir() else 0o664)
    assert (published / LABEL).is_file()
    assert executor.discover('a')['results'] == []


def test_local_directory_mode_uses_destination_group_without_changing_file_policy(setup):
    root, payload, rows, write, config, request = setup
    rows[0].update(publication_directory_mode='0775')
    write()
    probe = root / 'a' / 'mode-probe'
    probe.touch()
    file_mode = stat.S_IMODE(probe.stat().st_mode)
    assert Executor(config).submit(request)['status'] == 'completed'
    published = root / 'a' / payload.name
    for path in (published, published / 'empty-directory'):
        assert path.stat().st_gid == probe.stat().st_gid
        assert stat.S_IMODE(path.stat().st_mode) == 0o775
    assert stat.S_IMODE((published / 'data.txt').stat().st_mode) == file_mode
    assert stat.S_IMODE((root / '.landingzones-staging-a').stat().st_mode) & 0o077 == 0


def test_move_keeps_source_when_publication_permissions_cannot_be_applied(setup, monkeypatch):
    root, payload, rows, write, config, request = setup
    rows[0].update(operation='move', publication_group=grp.getgrgid(os.getegid()).gr_name)
    write()

    def denied(fd, mode):
        raise PermissionError('group publication denied')

    monkeypatch.setattr(adapters.os, 'fchmod', denied)
    state = Executor(config).submit(request)
    assert state['status'] != 'completed'
    assert 'group publication denied' in step(state)['attempts'][-1]['error']
    assert payload.exists()
    assert not (root / 'a/run-123').exists()


def test_move_cleanup_failure_keeps_output_private_and_resumes(setup, monkeypatch):
    root, payload, rows, write, config, request = setup
    rows[0]['operation'] = 'move'
    write()
    original = source_module.cleanup
    def interrupt(source, accepted):
        (source / 'empty.txt').unlink()
        raise PermissionError('cleanup interrupted')
    monkeypatch.setattr(source_module, 'cleanup', interrupt)
    executor = Executor(config)
    state = executor.submit(request)
    assert state['status'] == 'blocked'
    assert not (root / 'a/run-123').exists()
    assert (root / '.landingzones-staging-a' / step(state)['step_id'] / 'data.txt').exists()
    monkeypatch.setattr(source_module, 'cleanup', original)
    state = executor.resume(state['request_id'])
    assert state['status'] == 'completed' and not payload.exists()
    assert [a['phase'] for a in step(state)['attempts']] == ['transfer', 'cleanup', 'cleanup', 'promotion']


@pytest.mark.parametrize('operation', ['copy', 'move'])
def test_crash_after_rename_and_immediate_consumption_never_resends(setup, monkeypatch, operation):
    root, payload, rows, write, config, request = setup
    rows[0]['operation'] = operation
    write()
    original = LocalAdapter.promote
    def crash(self, relative, final):
        if operation == 'move':
            assert not payload.exists()  # cleanup must precede publication
        original(self, relative, final)
        shutil.rmtree(self.root / final)
        raise SystemExit('crash before success record')
    monkeypatch.setattr(LocalAdapter, 'promote', crash)
    executor = Executor(config)
    with pytest.raises(SystemExit):
        executor.submit(request)
    monkeypatch.setattr(LocalAdapter, 'promote', original)
    state = executor.submit(request)
    assert state['status'] == 'completed'
    assert not (root / 'a/run-123').exists()
    assert sum(a['phase'] == 'transfer' for a in step(state)['attempts']) == 1


def test_publication_failure_after_cleanup_recovers_on_discovery(setup, monkeypatch):
    root, payload, rows, write, config, request = setup
    rows[0]['operation'] = 'move'
    write()
    original = LocalAdapter.promote
    def fail(*args):
        raise PermissionError('rename failed')
    monkeypatch.setattr(LocalAdapter, 'promote', fail)
    executor = Executor(config)
    state = executor.submit(request)
    assert state['status'] == 'blocked' and not payload.exists()
    monkeypatch.setattr(LocalAdapter, 'promote', original)
    result = executor.discover('a')
    assert result['results'][0]['status'] == 'completed'
    assert (root / 'a/run-123/data.txt').read_text() == 'accepted data'


@pytest.mark.parametrize('previously_cleaned', [False, True])
def test_exclusive_local_rename_recovers_unsupported_atomic_move(setup, monkeypatch, previously_cleaned):
    root, payload, rows, write, config, request = setup
    rows[0]['operation'] = 'move'
    write()

    def unsupported(source, destination):
        raise OSError(errno.EINVAL, 'Invalid argument', str(destination))

    monkeypatch.setattr(adapters, '_rename_noreplace', unsupported)
    with monkeypatch.context() as previous_version:
        if previously_cleaned:
            previous_version.setattr(LocalAdapter, 'check_move_publication', lambda *args: None)
        state = Executor(config).submit(request)

    assert state['status'] == 'blocked'
    assert payload.exists() == (not previously_cleaned)
    assert step(state)['attempts'][-1]['phase'] == ('promotion' if previously_cleaned else 'cleanup')
    stage = root / '.landingzones-staging-a' / step(state)['step_id']
    assert (stage / 'data.txt').read_text() == 'accepted data'

    settings = yaml.safe_load(config.read_text())
    settings.update(local_path_base='.', exclusive_local_destinations=['a'])
    config.write_text(yaml.safe_dump(settings))
    executor = Executor(config)
    completed = executor.submit(request)
    assert completed['request_id'] == state['request_id']
    assert completed['status'] == 'completed'
    assert (root / 'a/run-123/data.txt').read_text() == 'accepted data'
    assert not stage.exists() and not payload.exists()
    assert sum(attempt['phase'] == 'transfer' for attempt in step(completed)['attempts']) == 1
    assert executor.submit(request) == completed


def test_checked_rename_preserves_a_destination_found_at_fallback(setup, monkeypatch):
    root, payload, rows, write, config, request = setup
    settings = yaml.safe_load(config.read_text())
    settings['exclusive_local_destinations'] = [str(root / 'a')]
    config.write_text(yaml.safe_dump(settings))

    def unsupported(source, destination):
        destination.mkdir()
        raise OSError(errno.EINVAL, 'Invalid argument', str(destination))

    monkeypatch.setattr(adapters, '_rename_noreplace', unsupported)
    state = Executor(config).submit(request)
    assert step(state)['status'] == 'parked'
    assert 'Destination already exists' in step(state)['attempts'][-1]['error']
    assert list((root / 'a/run-123').iterdir()) == []
    assert (root / '.landingzones-staging-a' / step(state)['step_id'] / 'data.txt').is_file()
    assert payload.is_dir()


def test_independent_centers_preserve_identity_and_itinerary(setup):
    root, payload, rows, write, config, request = setup
    request['itinerary'] = ['a', 'b']
    first = Executor(config).submit(request)
    label = json.loads((root / 'a/run-123' / LABEL).read_text())
    rows[0].update(identifiers='b', flow_group='b', source=str(root / 'a'), destination=str(root / 'b'),
                   readiness_policy='managed_ready', operation='move')
    write()
    settings = yaml.safe_load(config.read_text())
    settings['state_dir'] = str(root / 'other-state')
    config.write_text(yaml.safe_dump(settings))
    second = Executor(config).discover('b')['results'][0]
    assert second['payload_id'] == first['payload_id'] == label['package_id']
    assert second['payload_version'] == first['payload_version']
    assert second['run_id'] == first['run_id']
    assert step(second)['itinerary_status'] == 'on_plan'
    assert not (root / 'a/run-123').exists()
    assert (root / 'b/run-123' / LABEL).exists()


def test_known_old_label_preserves_identity_changed_label_requires_policy(setup):
    root, payload, rows, write, config, request = setup
    executor = Executor(config)
    label = executor.preflight(request)['label']
    label['schema_version'] = 0
    (payload / LABEL).write_text(json.dumps(label))
    plan = executor.preflight(request)
    assert plan['label']['package_id'] == label['package_id']
    assert plan['label']['schema_version'] == 1
    (payload / 'data.txt').write_text('trimmed data')
    with pytest.raises(ValueError, match='relabel'):
        executor.preflight(request)
    rows[0]['admission_policy'] = 'relabel'
    write()
    new = executor.preflight(request)['label']
    assert new['package_id'] != label['package_id']
    assert new['source_metadata'] == label
    assert 'parent_package_ids' not in new  # no invented lineage


def test_legacy_tsv_is_preserved_but_not_claimed_as_verified_identity(setup):
    root, payload, rows, write, config, request = setup
    (payload / '.landing_zones').mkdir()
    (payload / '.landing_zones/landingzone-run-metadata.tsv').write_text('run_id\told-id\n')
    with pytest.raises(ValueError, match='relabel'):
        Executor(config).submit(request)
    rows[0]['admission_policy'] = 'relabel'
    write()
    state = Executor(config).submit(request)
    assert state['payload_id'] != 'old-id'
    assert 'old-id' in state['label']['source_metadata']['legacy_metadata_tsv']


def test_readiness_is_not_created_by_relabelling(setup):
    root, payload, rows, write, config, request = setup
    (payload / '.ready').unlink()
    rows[0]['admission_policy'] = 'relabel'
    write()
    assert Executor(config).discover('a')['results'][0]['status'] == 'waiting'
    assert not (root / 'a/run-123').exists()


@pytest.mark.parametrize('operation', ['copy', 'move'])
def test_named_marker_controls_discovery_and_explicit_pickup(setup, operation):
    root, payload, rows, write, config, request = setup
    filename = 'transfer complete.txt'
    marker = payload / filename
    rows[0].update(readiness_policy='marker_file', readiness_marker=filename, operation=operation)
    write()
    executor = Executor(config)

    # The producer's folder and its partial data are visible during a long copy.
    # The legacy .ready file and a similarly named nested file do not admit it.
    (payload / 'empty-directory' / filename).touch()
    for contents in ('first part', 'first part and the rest'):
        (payload / 'data.txt').write_text(contents)
        discovered = executor.discover('a')
        assert discovered['results'] == [] and discovered['scan']['folders'] == 0
        assert not (root / 'a' / payload.name).exists()
    with pytest.raises(ValueError, match=filename):
        executor.submit(request)
    marker.mkdir()
    assert executor.discover('a')['results'] == []
    marker.rmdir()
    marker.symlink_to(payload / 'data.txt')
    assert executor.discover('a')['results'] == []
    marker.unlink()

    marker.write_text('producer finished')
    (payload / HOLD_MARKER).touch()
    assert executor.discover('a')['results'][0]['reason'] == HOLD_MARKER
    (payload / HOLD_MARKER).unlink()
    discovered = executor.discover('a')
    assert discovered['scan']['ready'] == 1
    state, = discovered['results']
    assert state['status'] == 'completed' and step(state)['definition']['readiness_marker'] == filename
    delivered = root / 'a' / payload.name
    assert (delivered / filename).read_text() == 'producer finished'
    assert (delivered / 'data.txt').read_text() == 'first part and the rest'
    assert payload.exists() == (operation == 'copy')


def test_named_marker_is_rechecked_before_discovery_admits(setup, monkeypatch):
    _, payload, rows, write, config, _ = setup
    marker = payload / 'complete.flag'
    marker.touch()
    rows[0].update(readiness_policy='marker_file', readiness_marker=marker.name)
    write()
    executor = Executor(config)
    discover = executor._discover

    def remove_marker(*args):
        marker.unlink()
        return discover(*args)

    monkeypatch.setattr(executor, '_discover', remove_marker)
    assert executor.discover('a')['results'] == []
    assert payload.is_dir()


@pytest.mark.parametrize('policy, filename', [
    ('marker_file', ''), ('marker_file', '../complete'), ('marker_file', 'nested/complete'),
    ('marker_file', HOLD_MARKER), ('managed_ready', 'complete.flag'),
])
def test_invalid_named_marker_configuration_is_rejected(setup, policy, filename):
    _, _, rows, write, config, request = setup
    rows[0].update(readiness_policy=policy, readiness_marker=filename)
    write()
    with pytest.raises(ValueError, match='readiness_marker'):
        Executor(config).preflight(request)


def test_destination_conflict_is_parked_before_cleanup(setup):
    root, payload, rows, write, config, request = setup
    rows[0]['operation'] = 'move'
    write()
    (root / 'a/run-123').mkdir()
    executor = Executor(config)
    state = executor.submit(request)
    assert step(state)['status'] == 'parked' and payload.exists()
    assert executor.resume(state['request_id']) == state
    (root / 'a/run-123').rmdir()
    assert executor.resume(state['request_id'], retry_parked=True)['status'] == 'completed'


def test_monitoring_failure_does_not_block_execution(setup):
    root, payload, rows, write, config, request = setup
    (root / 'events.tsv').mkdir()
    with pytest.warns(UserWarning, match='Event append failed'):
        assert Executor(config).submit(request)['status'] == 'completed'


def test_untrusted_symlinks_and_fanout_are_rejected(setup):
    root, payload, rows, write, config, request = setup
    (payload / 'escape').symlink_to(root / 'a', target_is_directory=True)
    with pytest.raises(ValueError, match='Symlinks'):
        Executor(config).preflight(request)
    (payload / 'escape').unlink()
    request.pop('connection')
    request['deliveries'] = [{'flow_group': 'a'}, {'flow_group': 'b'}]
    with pytest.raises(ValueError, match='exactly one'):
        Executor(config).preflight(request)


def test_intake_and_downstream_copy(setup):
    root, payload, rows, write, config, request = setup
    user = root / 'user-output'
    user.mkdir()
    payload.rename(user / payload.name)
    request['intake'] = dict(source_path=str(user / payload.name), input_root=str(payload.parent), operation='move')
    state = Executor(config).submit(request)
    assert state['status'] == 'completed'
    assert payload.exists() and not (user / payload.name).exists()


def test_cli_discovery(setup):
    from landingzones.cli import main
    root, payload, rows, write, config, request = setup
    assert main(['--config', str(config), 'transfer', 'discover', '--connection', 'a']) == 0


def enable_route_heartbeat(config):
    settings = yaml.safe_load(config.read_text())
    settings['transfer_heartbeats'] = {'a': 3600}
    config.write_text(yaml.safe_dump(settings))


def test_route_heartbeat_schedule_cleanup_and_reporting(setup, monkeypatch):
    root, payload, rows, _, config, _ = setup
    shutil.rmtree(payload)
    enable_route_heartbeat(config)
    from types import SimpleNamespace
    clock = SimpleNamespace(time=lambda: 10_000)
    monkeypatch.setattr(route_heartbeat, 'time', clock)
    executor = Executor(config)
    assert executor.discover('a')['results'] == []
    assert Executor(config).discover('a')['results'] == []  # Persisted across executor processes.
    assert not list(payload.parent.iterdir()) and not list((root / 'a').iterdir())

    spool = root / 'events.tsv'
    database = f'sqlite:///{root / "monitor.sqlite"}'
    ingest_event_spool(database, spool)
    checks = query_route_heartbeats(database, latest=False)
    assert len(checks) == 1 and checks[0]['status'] == 'passed' and checks[0]['interval_seconds'] == 3600
    assert query_run_summaries(database) == []

    clock.time = lambda: 13_600
    executor.operator.change('routes', 'a', 'drain')
    assert executor.discover('a')['held']
    executor.operator.change('routes', 'a', 'resume')
    original_transfer = route_heartbeat._transfer

    def corrupt(step, source, destination, content, lock):
        original_transfer(step, source, destination, content, lock)
        Path(destination.file).write_bytes(b'wrong heartbeat')

    with monkeypatch.context() as patch:
        patch.setattr(route_heartbeat, '_transfer', corrupt)
        assert executor.discover('a')['status'] == 'completed'
    assert not list(payload.parent.iterdir()) and not list((root / 'a').iterdir())
    ingest_event_spool(database, spool)
    assert [check['status'] for check in query_route_heartbeats(database, latest=False)] == ['failed', 'passed']
    assert len(query_route_heartbeats(database)) == 1
    app = MonitoringApplication(database)
    report = app.respond('/')[2]
    assert 'Route heartbeats' in report and 'Verify destination bytes' in report
    assert query_run_summaries(database) == []
    assert json.loads(app.respond('/api/heartbeats', 'system=other')[2])['heartbeats'] == []

    clock.time = lambda: 17_200
    assert executor.discover('a')['status'] == 'completed'
    ingest_event_spool(database, spool)
    assert query_route_heartbeats(database)[0]['status'] == 'passed'
    assert len(query_route_heartbeats(database, latest=False)) == 3


def test_route_heartbeat_recovers_private_probe_after_cleanup_failure(setup, monkeypatch):
    root, payload, _, _, config, _ = setup
    shutil.rmtree(payload)
    enable_route_heartbeat(config)
    from types import SimpleNamespace
    clock = SimpleNamespace(time=lambda: 10_000)
    monkeypatch.setattr(route_heartbeat, 'time', clock)
    cleanup = route_heartbeat.ProbeLocation.cleanup

    def block_destination_cleanup(location):
        if location.path.parent == root / 'a':
            raise PermissionError('Fixture disables destination cleanup')
        cleanup(location)

    with monkeypatch.context() as patch:
        patch.setattr(route_heartbeat.ProbeLocation, 'cleanup', block_destination_cleanup)
        Executor(config).discover('a')
    remainder, = (root / 'a').iterdir()
    assert remainder.name.startswith('.landingzones-heartbeat-')
    checkpoint, = (root / 'state' / 'heartbeats').glob('*.json')
    assert json.loads(checkpoint.read_text())['probe'] in remainder.name

    clock.time = lambda: 13_600
    Executor(config).discover('a')
    assert not list((root / 'a').iterdir()) and not list(payload.parent.iterdir())
    assert 'probe' not in json.loads(checkpoint.read_text())
    database = f'sqlite:///{root / "monitor.sqlite"}'
    ingest_event_spool(database, root / 'events.tsv')
    assert [probe['status'] for probe in query_route_heartbeats(database, latest=False)] == ['passed', 'failed']


def test_runtime_lock_excludes_concurrent_execution(tmp_path):
    store = StateStore(tmp_path)
    with store.locked():
        with pytest.raises(BlockingIOError):
            with store.locked():
                pytest.fail('concurrent executor admitted')


@pytest.fixture
def filesystem_sftp(monkeypatch):
    """Exercise remote-source/destination APIs locally; never connect to a server."""
    from types import SimpleNamespace
    from landingzones.execution.adapters import SFTPAdapter
    class FilesystemSFTP:
        def lstat(self, path):
            return Path(path).lstat()
        def listdir_attr(self, path):
            return [SimpleNamespace(filename=p.name, st_mode=p.lstat().st_mode, st_size=p.lstat().st_size)
                    for p in Path(path).iterdir()]
        def open(self, path, mode):
            return open(path, mode)
        def get(self, source, target):
            shutil.copyfile(source, target)
        def put(self, source, target, confirm=True, callback=None):
            shutil.copyfile(source, target)
            if callback:
                size = Path(source).stat().st_size
                callback(size, size)
        def mkdir(self, path, mode=0o700):
            Path(path).mkdir(mode=mode)
        def rmdir(self, path):
            Path(path).rmdir()
        def remove(self, path):
            Path(path).unlink()
        def rename(self, source, target):
            if Path(target).exists():
                raise FileExistsError(target)
            Path(source).rename(target)
    def enter(self):
        self.sftp = FilesystemSFTP()
        self.check_path(self.root)
        return self
    monkeypatch.setattr(SFTPAdapter, '__enter__', enter)
    return FilesystemSFTP


def credentials(config):
    settings = yaml.safe_load(config.read_text())
    settings['credentials'] = {'test': {'private_key_file': '/unused/key', 'known_hosts_file': '/unused/hosts'}}
    config.write_text(yaml.safe_dump(settings))


@pytest.mark.parametrize('direction', ['pull', 'push'])
@pytest.mark.parametrize('transport', ['sftp', 'rsync'])
def test_route_heartbeat_uses_remote_transport(setup, filesystem_sftp, monkeypatch, direction, transport):
    root, payload, rows, write, config, _ = setup
    shutil.rmtree(payload)
    if transport == 'rsync':
        local_rsync_shell(root, monkeypatch)
    if direction == 'pull':
        scheme = 'ssh' if transport == 'rsync' else 'sftp'
        rows[0]['source'] = f'{scheme}://producer@example.invalid{payload.parent}'
    else:
        rows[0]['destination'] = f'sftp://receiver@example.invalid{root / "a"}'
    rows[0].update(credential_ref='test', adapter='local' if (transport, direction) == ('sftp', 'pull') else transport)
    write()
    credentials(config)
    enable_route_heartbeat(config)
    assert Executor(config).discover('a')['results'] == []
    database = f'sqlite:///{root / "monitor.sqlite"}'
    ingest_event_spool(database, root / 'events.tsv')
    assert query_route_heartbeats(database)[0]['status'] == 'passed'
    assert not list(payload.parent.iterdir()) and not list((root / 'a').iterdir())


@pytest.mark.parametrize('readiness_marker', ['', 'complete.flag'])
def test_configured_remote_pull_and_cleanup_use_local_handoff(setup, filesystem_sftp, readiness_marker):
    root, payload, rows, write, config, request = setup
    rows[0].update(source='sftp://producer@example.invalid' + str(payload.parent), operation='move')
    rows[0]['credential_ref'] = 'test'
    if readiness_marker:
        rows[0].update(readiness_policy='marker_file', readiness_marker=readiness_marker)
    write()
    credentials(config)
    executor = Executor(config)
    if readiness_marker:
        assert executor.discover('a')['scan']['folders'] == 0
        (payload / readiness_marker).touch()
    state = executor.discover('a')['results'][0]
    assert state['status'] == 'completed'
    assert not payload.exists()
    assert (root / 'a/run-123/data.txt').read_text() == 'accepted data'
    if readiness_marker:
        assert (root / 'a/run-123' / readiness_marker).is_file()


def configure_rsync_pull(setup, source_root=None):
    root, payload, rows, write, config, request = setup
    if source_root:
        payload.parent.rename(source_root)
        payload = source_root / payload.name
    rows[0].update(source='ssh://producer@example.invalid:2222' + str(payload.parent),
                   adapter='rsync', operation='move', verification='size', credential_ref='test')
    write()
    credentials(config)
    return root, payload, Executor(config), request


def test_rsync_pull_uses_private_stage_and_preserves_source_on_failure(setup, filesystem_sftp, monkeypatch):
    root, payload, executor, request = configure_rsync_pull(setup)
    local_ssh_shell(root, monkeypatch)
    commands = []

    def transfer(argv, *, input, pass_fds, **kwargs):
        import fcntl
        stage = Path(argv[-1])
        assert stage.parent == root / '.landingzones-staging-a'
        assert set(input.rstrip(b'\0').split(b'\0')) == {b'data.txt', b'empty.txt', b'empty-directory'}
        assert argv[0] == 'rsync' and '--protect-args' in argv
        assert argv[-2] == 'producer@example.invalid:' + str(payload) + '/'
        assert '--checksum' not in argv and '--remove-source-files' not in argv
        lock = root / 'state/execution.lock'
        assert len(pass_fds) == 1 and os.fstat(pass_fds[0]).st_ino == lock.stat().st_ino
        fd = os.open(lock, os.O_RDWR)
        try:
            with pytest.raises(BlockingIOError):
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        finally:
            os.close(fd)
        assert kwargs.get('timeout') is None
        scratch = stage.with_name('.rsync-' + stage.name)
        assert '--temp-dir=' + str(scratch) in argv
        commands.append(argv)
        if len(commands) == 1:
            (scratch / '.interrupted-file').write_text('incomplete')
            (stage / 'data.txt').write_text('part')
            raise subprocess.CalledProcessError(23, argv)
        for path in payload.iterdir():
            if path.is_dir():
                (stage / path.name).mkdir()
            elif path.name != '.ready':
                shutil.copyfile(path, stage / path.name)

    def no_sftp(*args):
        pytest.fail('Rsync pulls must not open SFTP')

    monkeypatch.setattr(adapters.SFTPAdapter, '__enter__', no_sftp)
    class FakeRsync:
        def __init__(self, argv, *, pass_fds, **kwargs):
            self.args = argv
            self.pass_fds = pass_fds
            self.returncode = None

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

        def communicate(self, input, timeout):
            try:
                transfer(self.args, input=input, pass_fds=self.pass_fds)
            except subprocess.CalledProcessError as error:
                self.returncode = error.returncode
                return None, error.stderr
            self.returncode = 0
            return None, b''

    popen = subprocess.Popen

    def local_process(argv, **kwargs):
        return FakeRsync(argv, **kwargs) if argv[0] == 'rsync' else popen(argv, **kwargs)

    monkeypatch.setattr(adapters.subprocess, 'Popen', local_process)
    state = executor.submit(request)
    assert state['status'] == 'blocked' and step(state)['attempts'][-1]['phase'] == 'transfer'
    assert payload.is_dir() and not (root / 'a' / payload.name).exists()
    assert not (root / 'state/source-cache').exists()
    retry = executor.resume(state['request_id'])
    assert retry['status'] == 'completed' and retry['request_id'] == state['request_id']
    assert len(commands) == 2 and commands[0] == commands[1]
    assert not list((root / '.landingzones-staging-a').iterdir())
    assert not payload.exists() and (root / 'a/run-123/data.txt').read_text() == 'accepted data'


def local_ssh_shell(root, monkeypatch):
    bin_dir = root / 'bin'
    bin_dir.mkdir()
    ssh = bin_dir / 'ssh'
    ssh.write_text('#!/bin/sh\nfor arg do last=$arg; done\n'
                   'case "$last" in "python3 -I -S -c "*|"python3 -I -S -u -c "*) exec sh -c "$last";; esac\n'
                   'while [ "$#" -gt 0 ] && [ "$1" != rsync ]; do shift; done\n'
                   '[ "$1" = rsync ] && [ "$2" = --server ] || exit 2\n'
                   'exec "$@"\n')
    ssh.chmod(0o700)
    monkeypatch.setenv('PATH', str(bin_dir) + os.pathsep + os.environ['PATH'])


def local_rsync_shell(root, monkeypatch):
    # Simulate only SSH transport: both sides execute the installed rsync locally.
    rsync = shutil.which('rsync')
    help_text = subprocess.check_output([rsync, '--help'], text=True) if rsync else ''
    if '--protect-args' not in help_text and '--secluded-args' not in help_text:
        pytest.skip('Requires rsync with protected arguments')
    local_ssh_shell(root, monkeypatch)


@pytest.mark.parametrize('readiness_marker', ['', 'producer complete.txt'])
def test_real_rsync_pull_over_local_shell_fixture(setup, filesystem_sftp, monkeypatch, readiness_marker):
    root, _, rows, _, _, _ = setup
    if readiness_marker:
        rows[0].update(readiness_policy='marker_file', readiness_marker=readiness_marker)
    root, payload, executor, request = configure_rsync_pull(setup, root / 'input [ab]')
    # A generator using an unescaped source glob would read this other queue.
    shadow = root / 'input a' / payload.name
    shadow.mkdir(parents=True)
    (shadow / 'data.txt').write_text('wrong queue')
    local_rsync_shell(root, monkeypatch)
    (payload / 'nested files').mkdir()
    special = Path('nested files') / 'data [part 1]; a.fastq'
    (payload / special).write_bytes(b'sequence')
    (payload / '.dotfile').write_bytes(b'hidden')
    (payload / '.landing_zones').mkdir()
    (payload / '.landing_zones/metadata').touch()
    if readiness_marker:
        assert executor.discover('a')['scan']['folders'] == 0
        (payload / readiness_marker).touch()
    state = executor.submit(request)
    assert state['status'] == 'completed', step(state)['attempts']
    published = root / 'a' / payload.name
    assert (published / special).read_bytes() == b'sequence'
    assert (published / '.dotfile').read_bytes() == b'hidden'
    assert (published / 'empty-directory').is_dir()
    assert not (published / '.ready').exists() and not (published / '.landing_zones').exists()
    if readiness_marker:
        assert (published / readiness_marker).is_file()
    assert not payload.exists() and not (root / 'state/source-cache').exists()


def test_ssh_publication_fallback_preserves_an_existing_directory(tmp_path, monkeypatch):
    # Exercise the receiver fallback for filesystems without RENAME_NOREPLACE.
    monkeypatch.setattr(ssh_filesystem.ctypes, 'CDLL', lambda *args, **kwargs: object())
    root = tmp_path.resolve() / 'incoming'
    stage = root.parent / '.landingzones-staging-incoming' / 'package'
    published = root / 'package'
    stage.mkdir(parents=True)
    published.mkdir(parents=True)
    operation = {'action': 'rename', 'path': str(stage), 'destination': str(published)}

    with pytest.raises(FileExistsError):
        ssh_filesystem.run_operation(str(root), operation)
    assert stage.is_dir() and published.is_dir()
    published.rmdir()
    ssh_filesystem.run_operation(str(root), operation)
    assert published.is_dir() and not stage.exists()


@pytest.mark.parametrize('remote_source', [False, True])
def test_size_only_move_does_not_hash_payload_and_preserves_known_label(setup, filesystem_sftp, monkeypatch, remote_source):
    root, payload, rows, write, config, _ = setup
    previous = admit(adapters.manifest(payload))
    (payload / LABEL).write_text(json.dumps(previous))
    rows[0].update(operation='move', verification='size')
    if remote_source:
        rows[0].update(source='sftp://producer@example.invalid' + str(payload.parent), credential_ref='test')
        credentials(config)
    write()

    def unexpected_digest(*args):
        pytest.fail('Size-only verification hashed payload bytes')

    monkeypatch.setattr(adapters, 'digest', unexpected_digest)
    state, = Executor(config).discover('a')['results']
    assert state['status'] == 'completed'
    assert state['manifest']['data.txt'] == {'kind': 'file', 'size': len('accepted data')}
    assert not payload.exists()
    published = root / 'a' / payload.name
    assert (published / 'data.txt').read_text() == 'accepted data'
    label = json.loads((published / LABEL).read_text())
    assert label['package_id'] == previous['package_id']
    assert label['content_version'] == previous['content_version']
    assert label['verification'] == 'size'


def test_size_only_move_keeps_source_after_staging_size_changes(setup, monkeypatch):
    root, payload, rows, write, config, request = setup
    rows[0].update(operation='move', verification='size')
    write()
    copy = LocalAdapter.copy

    def truncate_stage(transport, source, relative, accepted):
        copy(transport, source, relative, accepted)
        (transport.root / relative / 'data.txt').write_text('short')

    monkeypatch.setattr(LocalAdapter, 'copy', truncate_stage)
    state = Executor(config).submit(request)
    assert state['status'] == 'blocked'
    assert step(state)['attempts'][-1]['error'] == 'Staging verification failed'
    assert (payload / 'data.txt').read_text() == 'accepted data'
    assert not (root / 'a' / payload.name).exists()


def test_size_only_copy_reuses_a_completed_checksum_receipt(setup):
    root, payload, rows, write, config, request = setup
    first = Executor(config).submit(request)
    assert first['status'] == 'completed'
    shutil.rmtree(root / 'a' / payload.name)
    rows[0]['verification'] = 'size'
    write()
    repeat, = Executor(config).discover('a')['results']
    assert repeat['request_id'] == first['request_id']
    assert payload.exists()
    assert not (root / 'a' / payload.name).exists()


def test_legacy_size_copy_receipt_can_resume_with_its_checksum_manifest(setup, monkeypatch):
    root, payload, rows, write, config, request = setup
    rows[0]['verification'] = 'size'
    write()

    def inspect_with_checksum(source, name):
        return adapters.manifest(source.root / name)

    def unavailable(*args):
        raise OSError('copy unavailable')

    with monkeypatch.context() as patch:
        patch.setattr(source_module.Source, 'inspect', inspect_with_checksum)
        patch.setattr(LocalAdapter, 'copy', unavailable)
        saved = Executor(config).submit(request)
    assert saved['status'] == 'blocked'
    assert 'sha256' in saved['manifest']['data.txt']

    resumed = Executor(config).resume(saved['request_id'])
    assert resumed['status'] == 'completed'
    assert payload.exists()
    assert (root / 'a' / payload.name / 'data.txt').read_text() == 'accepted data'


def test_size_only_remote_move_keeps_source_until_publication(setup, openssh_pipe, monkeypatch):
    root, payload, rows, write, config, request = setup
    rows[0].update(destination='sftp://receiver@example.invalid' + str(root / 'a'),
                   adapter='sftp', operation='move', verification='size', credential_ref='test')
    write()
    credentials(config)

    def unexpected_digest(*args):
        pytest.fail('Size-only verification hashed payload bytes')

    def unavailable(*args):
        raise OSError('publication unavailable')

    monkeypatch.setattr(adapters, 'digest', unexpected_digest)
    with monkeypatch.context() as patch:
        patch.setattr(adapters.SFTPAdapter, 'promote', unavailable)
        blocked = Executor(config).submit(request)
    assert blocked['status'] == 'blocked'
    assert payload.is_dir()
    assert not (root / 'a' / payload.name).exists()
    completed = Executor(config).resume(blocked['request_id'])
    assert completed['status'] == 'completed'
    assert step(completed)['published'] and step(completed)['cleaned']
    assert (root / 'a' / payload.name / 'data.txt').read_text() == 'accepted data'
    assert not payload.exists()


def test_sftp_copy_receipt_and_remote_move_capability_gate(setup, filesystem_sftp):
    root, payload, rows, write, config, request = setup
    rows[0].update(destination='sftp://receiver@example.invalid' + str(root / 'a'), adapter='sftp')
    rows[0]['credential_ref'] = 'test'
    write()
    credentials(config)
    executor = Executor(config)
    state = executor.submit(request)
    assert state['status'] == 'completed' and payload.exists()
    assert json.loads((root / 'a/run-123' / LABEL).read_text())['package_id'] == state['payload_id']
    rows[0].update(operation='move', adapter='rsync', destination='ssh://receiver@example.invalid' + str(root / 'a'))
    write()
    with pytest.raises(ValueError, match='durable publication support'):
        executor.preflight(dict(request, idempotency_key='move'))
    assert payload.exists()



@pytest.fixture
def openssh_pipe(monkeypatch):
    """Speak SFTP to a child process over a Unix socketpair on the test machine."""
    from contextlib import ExitStack
    import subprocess
    from landingzones.execution.adapters import SFTPAdapter
    paramiko = pytest.importorskip('paramiko')
    binary = next((p for p in ('/usr/libexec/sftp-server', '/usr/lib/openssh/sftp-server')
                   if Path(p).is_file()), None)
    if not binary:
        pytest.skip('OpenSSH SFTP test program unavailable')

    class Channel(socket.socket):
        def get_name(self):
            return 'local-test'

    def enter(self):
        self.stack = ExitStack()
        child, client = socket.socketpair()
        with child:
            self.stack.enter_context(subprocess.Popen([binary], stdin=child, stdout=child))
        channel = self.stack.enter_context(Channel(fileno=client.detach()))
        self.sftp = self.stack.enter_context(paramiko.SFTPClient(channel))
        return self

    monkeypatch.setattr(SFTPAdapter, '__enter__', enter)
    monkeypatch.setattr(SFTPAdapter, '__exit__', lambda self, *args: self.stack.close())


@pytest.mark.parametrize('directory_mode', ['2770', '2775'])
def test_sftp_copy_publishes_inheritable_directories_and_keeps_source(setup, openssh_pipe, directory_mode):
    root, payload, rows, write, config, request = setup
    gid = (root / 'a').stat().st_gid
    (payload / 'empty-directory' / 'nested.txt').write_text('nested')
    rows[0].update(destination='sftp://receiver@example.invalid' + str(root / 'a'),
                   adapter='sftp', credential_ref='test', publication_group=grp.getgrgid(gid).gr_name,
                   publication_directory_mode=directory_mode)
    write()
    credentials(config)
    assert Executor(config).submit(request)['status'] == 'completed'
    published = root / 'a' / payload.name
    for path in (published, *published.rglob('*')):
        assert path.stat().st_gid == gid
        assert stat.S_IMODE(path.stat().st_mode) == (int(directory_mode, 8) if path.is_dir() else 0o664)
    assert payload.is_dir()
    assert stat.S_IMODE((root / '.landingzones-staging-a').stat().st_mode) & 0o077 == 0


def test_inheritance_upgrade_preserves_receipts_for_collected_copies(setup):
    root, payload, rows, write, config, _ = setup
    first, = Executor(config).discover('a')['results']
    assert first['status'] == 'completed'
    shutil.rmtree(root / 'a' / payload.name)
    rows[0].update(publication_group=grp.getgrgid(os.getegid()).gr_name, publication_directory_mode='2770')
    write()
    repeat, = Executor(config).discover('a')['results']
    assert repeat['request_id'] == first['request_id']
    assert not (root / 'a' / payload.name).exists()


@pytest.mark.parametrize('transfer_adapter', ['sftp', 'rsync'])
@pytest.mark.parametrize('fault', ['none', 'wrong_group', 'sync_failed', 'lost_rename_reply', 'lost_and_collected'])
def test_remote_move_receipt_precedes_source_cleanup(setup, openssh_pipe, monkeypatch, fault, transfer_adapter):
    root, payload, rows, write, config, request = setup
    if transfer_adapter == 'rsync':
        local_rsync_shell(root, monkeypatch)
    gid = (root / 'a').stat().st_gid
    group = grp.getgrgid(gid).gr_name
    directory_mode = '0775' if fault == 'none' else '2770'
    rows[0].update(destination='sftp://receiver@example.invalid' + str(root / 'a'),
                   adapter=transfer_adapter, operation='move', credential_ref='test',
                   verification='size' if transfer_adapter == 'rsync' else 'checksum',
                   publication_group='missing-group' if fault == 'wrong_group' else group,
                   publication_directory_mode=directory_mode)
    write()
    credentials(config)
    published = root / 'a' / payload.name

    with monkeypatch.context() as patch:
        if fault == 'sync_failed':
            def unavailable(*args):
                raise OSError('receiver cannot flush the stage')
            adapter_type = adapters.RemoteRsyncAdapter if transfer_adapter == 'rsync' else adapters.SFTPAdapter
            patch.setattr(adapter_type, 'sync_directory', unavailable)
        if fault in ('lost_rename_reply', 'lost_and_collected'):
            promote = adapters.SFTPAdapter.promote
            def interrupted(transport, stage, final):
                promote(transport, stage, final)
                if fault == 'lost_and_collected':
                    shutil.rmtree(published)
                raise OSError('lost rename reply')
            patch.setattr(adapters.SFTPAdapter, 'promote', interrupted)
        result = Executor(config).submit(request)

    if fault != 'none':
        assert result['status'] == 'blocked' and payload.is_dir()
    if fault == 'wrong_group':
        assert not published.exists()
        return
    result = Executor(config).submit(request)
    if fault == 'lost_and_collected':
        assert result['status'] == 'blocked' and payload.is_dir()
        return
    assert result['status'] == 'completed' and not payload.exists()
    assert (published / 'data.txt').read_text() == 'accepted data'
    assert all(p.stat().st_gid == gid and stat.S_IMODE(p.stat().st_mode) == (int(directory_mode, 8) if p.is_dir() else 0o664)
               for p in (published, *published.rglob('*')))
    assert step(result)['published'] and step(result)['cleaned']

def test_ungrouped_rsync_move_retries_after_helper_acknowledgement_is_lost(setup, openssh_pipe, monkeypatch):
    root, payload, rows, write, config, request = setup
    local_rsync_shell(root, monkeypatch)
    rows[0].update(destination='sftp://receiver@example.invalid' + str(root / 'a'),
                   adapter='rsync', operation='move', verification='size', credential_ref='test')
    write()
    credentials(config)
    executor = Executor(config)
    calls = []
    helper = adapters.RemoteRsyncAdapter.receiver_publication

    def response_lost(transport, action, **kwargs):
        calls.append(action)
        helper(transport, action, **kwargs)
        if len(calls) == 1:
            raise OSError('connection lost after receiver flush')

    monkeypatch.setattr(adapters.RemoteRsyncAdapter, 'receiver_publication', response_lost)
    state = executor.submit(request)
    assert state['status'] == 'blocked' and payload.exists() and not (root / 'a' / payload.name).exists()
    def no_upload(*args, **kwargs):
        pytest.fail('A publication retry must use its existing staged package')
    monkeypatch.setattr(adapters.RemoteRsyncAdapter, 'push_directory', no_upload)
    completed = executor.resume(state['request_id'])
    assert completed['status'] == 'completed' and calls == ['prepare', 'prepare']
    assert not payload.exists() and (root / 'a' / payload.name / 'data.txt').read_text() == 'accepted data'


@pytest.mark.parametrize('fault', ['partial', 'wrong_size'])
def test_rsync_push_keeps_source_private_until_stage_is_verified(setup, filesystem_sftp, monkeypatch, fault):
    root, payload, rows, write, config, request = setup
    rows[0].update(destination='sftp://receiver@example.invalid' + str(root / 'a'),
                   adapter='rsync', operation='copy', credential_ref='test', verification='size')
    write()
    credentials(config)
    (payload / '.landing_zones').mkdir()
    (payload / '.landing_zones' / 'user-metadata').touch()
    local_rsync_shell(root, monkeypatch)
    executor = Executor(config)
    published = root / 'a' / payload.name
    real_copy = adapters.RemoteRsyncAdapter.copy_manifest

    def broken(self, source, destination, scratch, accepted, execution_lock):
        assert set(accepted) == {'empty-directory', 'empty.txt', 'data.txt'}
        assert execution_lock.fileno() >= 0
        if fault == 'partial':
            (Path(scratch) / '.interrupted').touch()
            raise OSError('interrupted rsync')
        real_copy(self, source, destination, scratch, accepted, execution_lock)
        (Path(destination.split(':', 1)[1]) / 'data.txt').write_bytes(b'short')

    with monkeypatch.context() as patch:
        patch.setattr(adapters.RemoteRsyncAdapter, 'copy_manifest', broken)
        state = executor.submit(request)
    assert state['status'] == 'blocked' and not published.exists() and payload.exists()
    work = step(state)
    assert work['attempts'][-1]['phase'] == 'transfer' and not work.get('staged')
    if fault == 'wrong_size':
        assert work['attempts'][-1]['error'] == 'Staging verification failed'
    result = executor.resume(state['request_id'], retry_parked=True)
    assert result['status'] == 'completed' and payload.is_dir()
    assert (published / 'data.txt').read_text() == 'accepted data'
    assert (published / 'empty-directory').is_dir()
    assert not (published / '.ready').exists() and not (published / '.landing_zones').exists()
    assert not list((root / '.landingzones-staging-a').iterdir())


def test_archive_transport_is_not_silently_excluded_as_metadata(setup):
    root, payload, rows, write, config, request = setup
    (payload / '.landing_zones').mkdir()
    (payload / '.landing_zones/landingzone-run-archive.tar').write_bytes(b'archive contents')
    rows[0]['admission_policy'] = 'relabel'
    write()
    with pytest.raises(ValueError, match='Legacy archive'):
        Executor(config).submit(request)


@pytest.mark.parametrize('marker,verification', [('Copy_complete.txt', 'size'), ('', 'checksum')])
@pytest.mark.parametrize('operation', ['copy', 'move'])
def test_native_tar_handoff_keeps_marker_separate_until_final_delivery(setup, monkeypatch, marker, verification, operation):
    root, payload, rows, write, config, _ = setup
    gid = (root / 'a').stat().st_gid
    rows[0].update(destination='sftp://receiver@example.invalid' + str(root / 'a'),
                   adapter='rsync', operation=operation, credential_ref='test', verification=verification,
                   readiness_policy='marker_file' if marker else 'managed_ready', readiness_marker=marker,
                   tar_payload='pack')
    local_ssh_shell(root, monkeypatch)

    def copy_tar_payload(self, source, destination, scratch, accepted, execution_lock):
        target = Path(destination.split(':', 1)[1])
        for filename in accepted:
            shutil.copyfile(Path(source) / filename, target / filename)

    monkeypatch.setattr(adapters.RemoteRsyncAdapter, 'copy_manifest', copy_tar_payload)
    write()
    credentials(config)
    executor = Executor(config)
    handoff = root / 'a' / payload.name
    (payload / 'empty-directory' / 'nested.txt').write_text('nested')

    if marker:
        assert executor.discover('a')['scan']['folders'] == 0
        assert not handoff.exists() and not (executor.store.root / 'source-cache').exists()
        (payload / marker).write_text('producer finished')
    if operation == 'move':
        promote = adapters.RemoteRsyncAdapter.promote

        def lose_acknowledgement(transport, relative, run_name):
            promote(transport, relative, run_name)
            raise OSError('publication acknowledgement lost')

        with monkeypatch.context() as patch:
            patch.setattr(adapters.RemoteRsyncAdapter, 'promote', lose_acknowledgement)
            interrupted, = executor.discover('a')['results']
        assert interrupted['status'] == 'blocked' and handoff.is_dir() and payload.is_dir()
        sent = executor.resume(interrupted['request_id'])
    else:
        sent, = executor.discover('a')['results']
        assert (payload / 'data.txt').read_text() == 'accepted data'
        rows[0]['operation'] = 'move'
        write()
        repeated, = Executor(config).discover('a')['results']
        assert repeated['request_id'] == sent['request_id']
        assert (payload / 'data.txt').read_text() == 'accepted data'
    assert sent['status'] == 'completed'
    assert payload.exists() == (operation == 'copy')
    assert {path.name for path in handoff.iterdir()} == {ARCHIVE, LABEL, *([marker] if marker else [])}
    with tarfile.open(handoff / ARCHIVE, 'r:') as archive:
        assert set(archive.getnames()) == {'data.txt', 'empty.txt', 'empty-directory', 'empty-directory/nested.txt'}
    envelope = json.loads((handoff / LABEL).read_text())
    assert envelope['tar_payload']['marker'] == (marker or None)
    if marker:
        assert (handoff / marker).read_text() == 'producer finished'

    rows[0].update(identifiers='deliver', flow_group='deliver', source=str(root / 'a'), destination=str(root / 'b'),
                   adapter='local', operation='move', credential_ref='', readiness_policy='managed_ready',
                   readiness_marker='', tar_payload='unpack', archive_handoff_label='TRUE')
    write()
    real_promote = LocalAdapter.promote
    promotions = []

    def check_staged(transport, relative, run_name):
        private_run = (transport.root / relative).resolve()
        assert not (transport.root / run_name).exists()
        assert not (private_run / ARCHIVE).exists()
        assert (private_run / 'data.txt').read_text() == 'accepted data'
        promotions.append(relative)
        if marker and len(promotions) == 1:
            raise OSError('interrupted before promotion')
        return real_promote(transport, relative, run_name)

    monkeypatch.setattr(LocalAdapter, 'promote', check_staged)
    receiver = Executor(config)
    delivered, = receiver.discover('deliver')['results']
    if marker:
        assert delivered['status'] == 'blocked' and not handoff.exists()
        delivered = receiver.resume(delivered['request_id'])
        assert len(promotions) == 2 and promotions[0] == promotions[1]
    assert delivered['status'] == 'completed' and delivered['run_id'] == sent['run_id']
    final = root / 'b' / payload.name
    assert not handoff.exists() and not (final / ARCHIVE).exists()
    assert (final / 'data.txt').read_text() == 'accepted data'
    assert (final / 'empty-directory' / 'nested.txt').read_text() == 'nested'
    assert (final / 'empty.txt').stat().st_size == 0
    if marker:
        assert (final / marker).read_text() == 'producer finished'
    label = json.loads((final / ARCHIVED_LABEL).read_text())
    assert label['manifest'] == envelope['tar_payload']['manifest']
    assert 'tar_payload' not in label
    assert all(path.stat().st_gid == gid for path in final.rglob('*'))


def test_completed_grouped_copy_receipt_matches_the_new_remote_move(setup):
    root, _, rows, write, config, request = setup
    group = grp.getgrgid((root / 'a').stat().st_gid).gr_name
    rows[0].update(destination='sftp://receiver@example.invalid' + str(root / 'a'),
                   adapter='rsync', operation='copy', credential_ref='test',
                   publication_group=group, publication_directory_mode='2775')
    write()
    credentials(config)
    copy = Executor(config).preflight(request)
    rows[0]['operation'] = 'move'
    write()
    move = Executor(config).preflight(request)
    receipt = {'receipt_key': copy['receipt_key'], 'manifest': copy['manifest']}
    assert _matches_receipt(dict(receipt, status='completed'), move)
    assert not _matches_receipt(dict(receipt, status='blocked'), move)


def test_unpack_route_delivers_existing_plain_handoff(setup):
    root, payload, rows, write, config, request = setup
    rows[0].update(tar_payload='unpack', operation='move')
    write()
    assert Executor(config).submit(request)['status'] == 'completed'
    assert not payload.exists()
    assert (root / 'a' / payload.name / 'data.txt').read_text() == 'accepted data'


@pytest.mark.parametrize('raw', ['{unknown format', 'null'])
def test_unknown_label_relabel_keeps_evidence_and_itinerary_discrepancy(setup, raw):
    root, payload, rows, write, config, request = setup
    (payload / LABEL).write_text(raw)
    rows[0]['admission_policy'] = 'relabel'
    write()
    request['itinerary'] = ['other-connection']
    state = Executor(config).submit(request)
    assert state['label']['source_metadata']['unparsed_label'] == raw
    assert step(state)['itinerary_status'] == 'discrepancy'


def test_destination_race_does_not_overwrite_other_publisher(setup, monkeypatch):
    root, payload, rows, write, config, request = setup
    original = LocalAdapter.promote
    def raced(self, relative, final):
        (self.root / final).mkdir()
        return original(self, relative, final)
    monkeypatch.setattr(LocalAdapter, 'promote', raced)
    state = Executor(config).submit(request)
    assert step(state)['status'] == 'parked'
    assert list((root / 'a/run-123').iterdir()) == []
    assert payload.exists()


def test_verified_copy_average_survives_completion_and_ingestion(setup, monkeypatch):
    from landingzones.execution import progress
    root, payload, rows, write, config, request = setup
    (payload / 'data.txt').write_bytes(b'x' * 2000000)
    # Advance only the copy clock. Pre/post source inspection must not affect the average.
    clock = [0.]
    original_copy = LocalAdapter.copy
    original_inspect = source_module.Source.inspect

    def copy(*args):
        clock[0] += 4
        return original_copy(*args)

    def inspect(*args):
        clock[0] += 10
        return original_inspect(*args)

    with monkeypatch.context() as patch:
        patch.setattr(LocalAdapter, 'copy', copy)
        patch.setattr(source_module.Source, 'inspect', inspect)
        patch.setattr(progress, 'time', type('Clock', (), {'monotonic': lambda: clock[0]}))
        result = Executor(config).submit(request)
    assert result['status'] == 'completed'
    database = f'sqlite:///{root / "monitoring.sqlite"}'
    ingest_event_spool(database, root / 'events.tsv')
    app = MonitoringApplication(database)
    detail = query_run_detail(database, result['run_id'])
    attempt, = [item for item in detail['attempts'] if item['phase'] == 'transfer']
    assert attempt['progress']['copy_seconds'] == 4
    assert attempt['progress']['average_bytes_per_second'] == 500000
    assert attempt['progress']['rate_bytes_per_second'] is None
    for path in ('/', '/runs/' + result['run_id']):
        html = app.respond(path)[2]
        assert '500 kB/s' in html and '4.00 s copying' in html
