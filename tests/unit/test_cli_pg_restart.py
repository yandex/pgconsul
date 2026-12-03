from unittest.mock import Mock, call, patch

import pytest
from kazoo.exceptions import KazooException, NodeExistsError

from src.exceptions import PostgresConnectionError, PostgresConnectionTimeout
from src.zk import ZookeeperException

with patch('src.read_config', create=True), patch('src.init_logging', create=True):
    from src import cli


@pytest.fixture
def restart(zk, monkeypatch):
    db = Mock()
    db.is_alive.return_value = True
    db.stop_postgresql.return_value = 0
    db.start_postgresql.return_value = 0
    zk.get_alive_hosts = Mock(return_value=['local', 'replica'])
    zk.get_host_maintenance_status = Mock(return_value='enable')
    zk.get_maintenance_status = Mock(return_value='enable')
    zk.write_maintenance_status = Mock(return_value=True)
    kazoo = zk._zk_client._kazoo
    calls = Mock()
    calls.attach_mock(kazoo.create, 'create')
    calls.attach_mock(db.is_alive, 'is_alive')
    calls.attach_mock(zk.get_alive_hosts, 'get_alive_hosts')
    calls.attach_mock(db.checkpoint, 'checkpoint')
    calls.attach_mock(db.stop_postgresql, 'stop')
    calls.attach_mock(db.start_postgresql, 'start')
    calls.attach_mock(zk.write_maintenance_status, 'maintenance')
    monkeypatch.setattr(cli, 'create_zk', Mock(return_value=zk))
    monkeypatch.setattr(cli, 'create_command_manager', Mock())
    monkeypatch.setattr(cli, 'create_postgres', Mock(return_value=db))
    monkeypatch.setattr(cli.helpers, 'get_hostname', lambda: 'local')
    monkeypatch.setattr(cli.helpers, 'await_for', lambda predicate, *_: predicate())

    def run(service='postgresql'):
        monkeypatch.setattr('sys.argv', ['pgconsul-util', 'restart', service, '-t', '17'])
        opts = cli.parse_args()
        return opts.action(opts, Mock())

    return run, db, zk, calls


@pytest.mark.parametrize('service', ['postgresql', 'pg'])
def test_restart_disables_maintenance_only_after_postgresql_is_ready(restart, monkeypatch, service):
    run, db, zk, calls = restart
    db.is_alive.side_effect = [True, PostgresConnectionTimeout(1), True]
    monkeypatch.setattr(cli.helpers, 'await_for', lambda predicate, *_: predicate() or predicate())

    run(service)

    assert calls.mock_calls == [
        call.is_alive(), call.create('/pgconsul/maintenance', value=b'enable'), call.get_alive_hosts(catch_except=False),
        call.checkpoint(), call.stop(timeout=17), call.start(timeout=17), call.is_alive(), call.is_alive(), call.maintenance('disable'),
    ]
    assert cli.create_zk.call_args.kwargs['lock_contender_name'] == cli.helpers.get_cli_lock_contender_name()
    assert {args[0] for args, _ in zk.get_host_maintenance_status.call_args_list} == {'local', 'replica'}


def test_restart_preserves_existing_maintenance(restart, caplog):
    run, db, zk, _ = restart
    zk._zk_client._kazoo.create.side_effect = NodeExistsError()

    with pytest.raises(RuntimeError, match='maintenance operation already exists'):
        run()

    db.stop_postgresql.assert_not_called()
    zk.write_maintenance_status.assert_not_called()
    assert 'Could not enable cluster maintenance' in caplog.text


def test_restart_logs_failure_to_enable_maintenance(restart, caplog):
    run, db, zk, _ = restart
    zk._zk_client._kazoo.create.side_effect = KazooException('connection lost')

    with pytest.raises(ZookeeperException, match='connection lost'):
        run()

    db.stop_postgresql.assert_not_called()
    zk.write_maintenance_status.assert_not_called()
    assert 'Could not enable cluster maintenance' in caplog.text


@pytest.mark.parametrize('hosts, pending_host', [([], None), (['replica'], 'local'), (['local', 'replica'], 'replica')])
def test_restart_requires_maintenance_confirmations(restart, hosts, pending_host):
    run, db, zk, _ = restart
    zk.get_alive_hosts.return_value = hosts
    zk.get_host_maintenance_status.side_effect = lambda host: None if host == pending_host else 'enable'

    with pytest.raises(RuntimeError, match='did not confirm maintenance'):
        run()

    db.checkpoint.assert_not_called()
    db.stop_postgresql.assert_not_called()
    zk.write_maintenance_status.assert_called_once_with('disable')


def test_restart_aborts_on_failed_zookeeper_read(restart, caplog):
    run, db, zk, _ = restart
    zk.get_alive_hosts.side_effect = ZookeeperException('connection lost')

    with pytest.raises(ZookeeperException, match='connection lost'):
        run()

    db.stop_postgresql.assert_not_called()
    assert 'Could not confirm cluster maintenance' in caplog.text


def test_failed_checkpoint_aborts_restart_and_releases_maintenance(restart, caplog):
    run, db, zk, _ = restart
    db.checkpoint.side_effect = PostgresConnectionError('checkpoint failed')

    with pytest.raises(PostgresConnectionError, match='checkpoint failed'):
        run()

    db.stop_postgresql.assert_not_called()
    zk.write_maintenance_status.assert_called_once_with('disable')
    assert 'Could not complete PostgreSQL checkpoint' in caplog.text


@pytest.mark.parametrize('rejected', [False, True])
def test_restart_reports_failure_to_disable_maintenance(restart, caplog, rejected):
    run, _, zk, _ = restart
    if rejected:
        zk.write_maintenance_status.return_value = False
    else:
        zk.write_maintenance_status.side_effect = ZookeeperException('connection lost')

    with pytest.raises(RuntimeError, match='restarted but cluster maintenance could not be disabled'):
        run()

    assert 'Could not disable cluster maintenance' in caplog.text


@pytest.mark.parametrize('failure', ['stop', 'start', 'readiness'])
def test_restart_keeps_maintenance_on_failure(restart, failure):
    run, db, zk, _ = restart
    db.stop_postgresql.return_value = int(failure == 'stop')
    db.start_postgresql.return_value = int(failure == 'start')
    db.is_alive.side_effect = [True, False]

    with pytest.raises(RuntimeError, match='PostgreSQL'):
        run()

    assert db.start_postgresql.called is (failure != 'stop')
    zk.write_maintenance_status.assert_not_called()
