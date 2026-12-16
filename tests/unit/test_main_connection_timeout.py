# encoding: utf-8
import json
from pathlib import Path

import pytest

from src.exceptions import PostgresConnectionTimeout
from src.host_recovery import rewind_flag_path
from src.types import DbState, ReplicationState, ZkState
from src.zk_client import ZkClientError
from tests.unit.state_fixtures import make_state_consul, state_cluster, state_consul  # noqa: F401


def test_timeout_protects_running_postgres_and_keeps_locks(state_consul, state_cluster, tmp_path):
    state_cluster.holders.update({'leader': ['me'], 'quorum/members/me': ['me']})
    state_consul.db.is_alive_and_in_terminal_state.side_effect = PostgresConnectionTimeout(1)
    state_consul.db.is_postgresql_running.return_value = True

    state_consul.run_iteration('100')

    status = json.loads((tmp_path / 'pgconsul.status').read_text())
    assert status['db_state'] == {
        'alive': False, 'running': True, 'role': None, 'connection_timed_out': True,
    }
    assert state_cluster.holders['leader'] == ['me']
    assert state_cluster.holders['quorum/members/me'] == ['me']
    state_consul.db.pgpooler.assert_not_called()
    state_consul.db.start_postgresql.assert_not_called()


def test_timeout_treats_failed_process_status_as_not_running(state_consul, tmp_path):
    state_consul.db.is_alive_and_in_terminal_state.side_effect = PostgresConnectionTimeout(1)
    state_consul.db.is_postgresql_running.side_effect = RuntimeError('status unavailable')

    state_consul.run_iteration('100')

    status = json.loads((tmp_path / 'pgconsul.status').read_text())
    assert status['db_state'] == {
        'alive': False, 'running': False, 'role': None, 'connection_timed_out': True,
    }
    state_consul.db.start_postgresql.assert_called_once_with()


def test_run_iteration_waits_for_resetup_when_rewind_flag_is_set(state_consul, state_cluster, tmp_path):
    state_cluster.holders['leader'] = ['me']
    Path(rewind_flag_path(str(tmp_path))).touch()

    state_consul.run_iteration('100')

    assert state_cluster.holders['leader'] == []
    assert json.loads((tmp_path / 'pgconsul.status').read_text())['status'] == 'waiting'
    state_consul.db.is_alive_and_in_terminal_state.assert_not_called()


@pytest.mark.parametrize('single_node', [True, False])
def test_timeout_with_zero_grace_period_restarts_postgres(state_cluster, tmp_path, single_node):
    consul = make_state_consul(state_cluster, tmp_path, pg_conn_failure_grace_period=0)
    state_cluster.records.update({'timeline': '7', 'all_hosts/me/ha': ''})
    if not single_node:
        state_cluster.records['all_hosts/other/ha'] = ''
    consul.run_iteration('100')
    state_cluster.holders['quorum/members/me'] = ['me']
    consul.db.is_alive_and_in_terminal_state.side_effect = PostgresConnectionTimeout(1)
    consul.db.is_postgresql_running.return_value = True

    consul.run_iteration('100')

    consul.db.pgpooler.assert_called_once_with('stop')
    consul.db.start_postgresql.assert_called_once_with()
    if single_node:
        consul.db.stop_archiving_wal_stopped.assert_not_called()
    else:
        assert state_cluster.holders['leader'] == []
        assert state_cluster.holders['quorum/members/me'] == []
        consul.db.stop_archiving_wal_stopped.assert_called_once_with()


def test_dead_iter_preserves_zookeeper_safety_check_before_grace_period(state_consul):
    state_consul.dead_iter(
        DbState(alive=False, running=True, connection_timed_out=True),
        ZkState(alive=False),
        is_in_terminal_state=True,
    )
    state_consul.db.pgpooler.assert_not_called()
    state_consul.db.start_postgresql.assert_not_called()


@pytest.mark.parametrize('role', ['primary', 'replica', None])
def test_run_iteration_fences_primary_or_detached_replica_when_zk_read_fails(state_consul, state_cluster, tmp_path, role):
    cluster = state_cluster
    state_consul.config.close_detached_after = 10
    state_consul.db.get_state.return_value = DbState(alive=role is not None, role=role)
    state_consul.db.get_replication_state.return_value = ReplicationState('sync', 'ANY 1(replica)')
    cluster.records.update({'replics_info': '[]', 'maintenance': 'enable'})
    before = dict(cluster.records)

    def disconnect(path):
        cluster.transport.is_alive.return_value = False
        raise ZkClientError('connection lost during state read')

    cluster.transport.get.side_effect = disconnect
    status = tmp_path / 'pgconsul.status'
    status.write_text('previous status')
    state_consul.run_iteration('100')
    if role is None:
        state_consul.db.pgpooler.assert_not_called()
    else:
        state_consul.db.pgpooler.assert_called_with('stop')
    if role == 'primary':
        state_consul.db.stop_archiving_wal.assert_called()
    else:
        state_consul.db.stop_archiving_wal.assert_not_called()
    cluster.transport.reconnect.assert_called()
    state_consul.db.start_postgresql.assert_not_called()
    assert cluster.records == before
    assert status.read_text() == 'previous status'
