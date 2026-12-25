# encoding: utf-8
import pytest

from src.types import DbState, ReplicationState, ZkState
from src.zk_client import ZkClientError
from tests.unit.state_fixtures import state_cluster, state_consul  # noqa: F401


def test_dead_iter_preserves_zookeeper_safety_check_before_grace_period(state_consul):
    state_consul.dead_iter(
        DbState(alive=False, running=True, connection_timed_out=True),
        ZkState(alive=False),
        is_in_terminal_state=True,
    )
    state_consul.db.pgpooler.assert_not_called()
    state_consul.db.request_postgresql_start.assert_not_called()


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
    state_consul.db.request_postgresql_start.assert_not_called()
    assert cluster.records == before
    assert status.read_text() == 'previous status'
