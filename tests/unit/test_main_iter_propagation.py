# coding: utf8
import json

import pytest

from src.exceptions import PostgresConnectionError, PostgresQueryError
from src.types import DbState, ReplicationState
from src.zk_client import ZkClientError
from tests.unit.state_fixtures import state_cluster, state_consul  # noqa: F401


@pytest.mark.parametrize('error', [PostgresConnectionError, PostgresQueryError])
def test_primary_iter_propagates_pooler_errors(state_consul, state_cluster, error):
    state_cluster.records['timeline'] = '7'
    state_cluster.holders['leader'] = ['me']
    state_consul.db.ensure_pooler_started.side_effect = error('pooler check failed')

    with pytest.raises(error, match='pooler check failed'):
        state_consul.primary_iter(state_consul.db.get_state(), state_cluster.zk.get_state())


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


def test_iteration_keeps_sync_when_membership_is_unavailable(state_consul, state_cluster):
    cluster = state_cluster
    cluster.records.update({'timeline': '7', 'all_hosts/me/ha': ''})
    state_consul.config.change_replication_type = True
    state_consul.db.get_replication_state.return_value = ReplicationState('sync', 'old-replica')
    children = cluster.transport.get_children.side_effect

    def unavailable_membership(path):
        if path == 'all_hosts':
            raise ZkClientError('membership unavailable')
        return children(path)

    cluster.transport.get_children.side_effect = unavailable_membership
    state_consul.run_iteration('100')
    state_consul.db.change_replication_type.assert_not_called()
    assert 'all_hosts/me/synchronous_standby_names/value' not in cluster.records
