# encoding: utf-8
import json

import pytest

from src.exceptions import PostgresConnectionTimeout
from src.types import DbState, ReplicationState, ZkState
from src.zk_client import ZkClientError
from tests.unit.state_fixtures import make_state_consul, state_cluster, state_consul  # noqa: F401


@pytest.mark.parametrize('grace_period', [60, 0])
def test_running_postgres_on_connection_timeout(state_cluster, tmp_path, grace_period):
    consul = make_state_consul(state_cluster, tmp_path, pg_conn_failure_grace_period=grace_period)
    state_cluster.records['timeline'] = '7'
    state_cluster.holders.update({'leader': ['me'], 'quorum/members/me': ['me']})
    consul.db.is_alive_and_in_terminal_state.side_effect = PostgresConnectionTimeout(1)
    consul.db.is_postgresql_running.return_value = True

    consul.run_iteration('100')

    assert json.loads((tmp_path / 'pgconsul.status').read_text())['db_state'] == {
        'alive': False, 'running': True, 'role': None, 'connection_timed_out': True,
    }
    if grace_period:
        assert state_cluster.holders['leader'] == ['me']
        assert state_cluster.holders['quorum/members/me'] == ['me']
        consul.db.pgpooler.assert_not_called()
        consul.db.start_postgresql.assert_not_called()
    else:
        assert not state_cluster.holders['leader']
        assert not state_cluster.holders['quorum/members/me']
        consul.db.pgpooler.assert_called_once_with('stop')
        consul.db.stop_archiving_wal_stopped.assert_called_once_with()
        consul.db.start_postgresql.assert_called_once_with()


def test_run_iteration_treats_failed_process_status_as_not_running(state_consul, tmp_path):
    state_consul.db.is_alive_and_in_terminal_state.side_effect = PostgresConnectionTimeout(1)
    state_consul.db.is_postgresql_running.side_effect = RuntimeError('status unavailable')

    state_consul.run_iteration('100')

    assert json.loads((tmp_path / 'pgconsul.status').read_text())['db_state'] == {
        'alive': False, 'running': False, 'role': None, 'connection_timed_out': True,
    }
    state_consul.db.start_postgresql.assert_called_once_with()


def test_successful_probe_resets_timeout_grace_period(state_consul, tmp_path):
    state_consul.db.is_alive_and_in_terminal_state.side_effect = [PostgresConnectionTimeout(1), (True, True)]
    state_consul.db.is_postgresql_running.return_value = True

    state_consul.run_iteration('100')
    timed_out = DbState.from_dict(json.loads((tmp_path / 'pgconsul.status').read_text())['db_state'])
    state_consul.run_iteration('100')
    state_consul.db.pgpooler.assert_not_called()

    # Reuse the same snapshot without starting another timeout series.
    state_consul.dead_iter(timed_out, state_consul.zk.get_state(), is_in_terminal_state=True)
    state_consul.db.pgpooler.assert_called_once_with('stop')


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
