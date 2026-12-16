# coding: utf8
"""
Tests for ADR-0002 §1: PostgresConnectionError / PostgresQueryError must
propagate from primary_iter / replica_iter / non_ha_replica_iter to
run_iteration() (the restart boundary). These methods must not swallow them.
"""
import json

import pytest

from src.exceptions import PostgresConnectionError, PostgresQueryError
from src.types import DbState, ReplicationState, ZkState
from src.zk_client import ZkClientError
from tests.unit.state_fixtures import state_cluster, state_consul  # noqa: F401


@pytest.mark.parametrize('error', [PostgresConnectionError, PostgresQueryError])
def test_primary_iter_propagates_database_errors(state_consul, state_cluster, error):
    state_cluster.holders['leader'] = ['me']
    state_consul.db.ensure_pooler_started.side_effect = error('db down')

    with pytest.raises(error):
        state_consul.primary_iter(DbState(timeline=1), ZkState(timeline=1, failover_state='finished'))


def test_replica_iter_propagates_connection_error(state_consul):
    state_consul.db.ensure_replaying_wal.side_effect = PostgresConnectionError('db down')
    zk_state = ZkState(alive=True, lock_holder='host1', replics_info=[], timeline=1)

    with pytest.raises(PostgresConnectionError):
        state_consul.replica_iter(DbState(role='replica', primary_fqdn='host1'), zk_state)


def test_non_ha_replica_iter_propagates_connection_error(state_consul):
    state_consul.config.stream_from = 'upstream'
    state_consul.db.ensure_restoring_wal.side_effect = PostgresConnectionError('db down')

    with pytest.raises(PostgresConnectionError):
        state_consul.non_ha_replica_iter(DbState(role='replica'), ZkState(alive=True, lock_holder='host1'))


@pytest.mark.parametrize('holder', [None, 'me'])
@pytest.mark.parametrize('replicas, failure', [(None, None), ([], None), ([], 'return_false'), ([], 'raise')])
def test_primary_resets_failover_only_when_replica_publication_did_not_fail(state_consul, state_cluster, holder, replicas, failure):
    cluster = state_cluster
    cluster.holders['leader'] = [] if holder is None else [holder]
    cluster.records.update({
        'timeline': '7', 'replics_info': '[{"application_name":"previous"}]',
        'all_hosts/me/replics_info': '[{"application_name":"previous"}]',
        'failover_state': 'promoting', 'current_promoting_host': 'me', 'failover_must_be_reset': '',
    })
    write = cluster.transport.write.side_effect

    def publish(path, value, **kwargs):
        if path == 'replics_info':
            if failure == 'return_false':
                return False
            if failure == 'raise':
                raise ZkClientError('replica publication failed')
        return write(path, value, **kwargs)

    cluster.transport.write.side_effect = publish
    state_consul.primary_iter(DbState(timeline=7, replics_info=replicas), cluster.zk.get_state())
    fail_write = failure is not None
    assert json.loads(cluster.records['replics_info']) == ([] if replicas is not None and not fail_write else [{'application_name': 'previous'}])
    assert json.loads(cluster.records['all_hosts/me/replics_info']) == ([] if replicas is not None else [{'application_name': 'previous'}])
    assert cluster.records['failover_state'] == ('promoting' if fail_write else 'finished')
    assert ('current_promoting_host' in cluster.records) is fail_write
    assert ('failover_must_be_reset' in cluster.records) is fail_write


def test_single_node_continues_on_failed_replica_write(state_consul, state_cluster):
    write = state_cluster.transport.write.side_effect

    def publish(path, value, **kwargs):
        if path == 'replics_info':
            return False
        return write(path, value, **kwargs)

    state_cluster.transport.write.side_effect = publish
    state_consul.single_node_primary_iter(DbState(timeline=1, replics_info=[]), ZkState(timeline=1))

    state_cluster.transport.write.assert_any_call('replics_info', '[]', makepath=True)
    assert 'replics_info' not in state_cluster.records
    assert state_cluster.records['timeline'] == '1'
    state_consul.db.ensure_pooler_started.assert_called_once_with()


def test_iteration_clears_single_node_policy_when_membership_refresh_fails(state_consul, state_cluster):
    cluster = state_cluster
    cluster.records.update({'timeline': '7', 'all_hosts/me/ha': '', 'failover_must_be_reset': ''})
    state_consul.run_iteration('100')
    assert 'is_single_node' in cluster.records
    state_consul.db.get_replication_state.return_value = ReplicationState('sync', 'old-replica')
    state_consul.db.change_replication_type.reset_mock()
    state_consul.db.ensure_pooler_started.reset_mock()
    state_consul.db.ensure_archiving_wal.reset_mock()
    children = cluster.transport.get_children.side_effect

    def unavailable_membership(path):
        if path == 'all_hosts':
            raise ZkClientError('membership unavailable')
        return children(path)

    cluster.transport.get_children.side_effect = unavailable_membership
    state_consul.run_iteration('100')
    state_consul.db.ensure_pooler_started.assert_not_called()
    state_consul.db.ensure_archiving_wal.assert_not_called()
    state_consul.db.change_replication_type.assert_not_called()
    assert 'all_hosts/me/synchronous_standby_names/value' not in cluster.records
    assert 'failover_must_be_reset' not in cluster.records
