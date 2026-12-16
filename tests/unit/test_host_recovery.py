from types import SimpleNamespace
from unittest.mock import Mock, call

import pytest

from src import helpers
from src.host_recovery import HostRecovery, rewind_flag_is_set
from src.pg import Postgres
from src.types import DbState, ReplicaInfo, WalReceiverInfo, ZkState
from src.zk import Zookeeper


@pytest.fixture
def recovery(tmp_path):
    config = SimpleNamespace(
        stream_from=None, primary_unavailability_timeout=0, primary_switch_disable_archive_restore=True,
        replication_slots_polling=False, recovery_timeout=60, max_rewind_retries=1, working_dir=str(tmp_path),
    )
    db = Mock(spec_set=Postgres)
    db.is_host_unreachable.return_value = False
    db.is_postgresql_running.return_value = False
    db.postgresql_start_pending.return_value = False
    db.get_configured_primary_fqdn.return_value = 'old'
    db.repoint_replica_to.return_value = True
    db.prepare_rewind_source.return_value = True
    zk = Mock(spec_set=Zookeeper)
    zk.get_host_op.return_value = None
    zk.write_host_op.return_value = True
    zk.get_current_lock_holder.return_value = 'primary'
    zk.get_timeline.return_value = 2
    zk.get_switchover_state.return_value = None
    zk.get_failover_state.return_value = None
    return HostRecovery(db, zk, config)


@pytest.mark.parametrize('leader', ['primary', 'candidate'])
def test_side_replica_follows_candidate_until_switchover_finishes(recovery, leader):
    switching = ZkState(alive=True, lock_holder='primary', switchover_candidate='candidate', switchover_state='initiated')
    replica = DbState(role='replica', running=True)
    recovery.return_to_cluster(switching, replica, 'replica')
    recovery.db.repoint_replica_to.assert_called_once_with('candidate')
    recovery.db.stop_restoring_wal.assert_called_once_with()
    recovery.db.pgpooler.assert_not_called()

    recovery.db.get_configured_primary_fqdn.return_value = 'candidate'
    recovery.return_to_cluster(switching, replica, 'replica')
    recovery.db.repoint_replica_to.assert_called_once_with('candidate')

    settled = ZkState(alive=True, lock_holder=leader, timeline=3)
    recovery.db.replay_lsn.return_value = 100
    recovery.db.replayed_past_fork.return_value = False
    recovery.return_to_cluster(settled, replica, 'replica')
    expected = [call('candidate')] if leader == 'candidate' else [call('candidate'), call('primary')]
    assert recovery.db.repoint_replica_to.call_args_list == expected
    recovery.db.ensure_restoring_wal.assert_called_once_with()


def test_failover_follows_the_lock_holder_during_promotion(recovery):
    cluster = ZkState(alive=True, lock_holder='primary', failover_state='promoting')
    recovery.return_to_cluster(cluster, DbState(role='replica'), 'replica')
    recovery.db.repoint_replica_to.assert_called_once_with('primary')
    recovery.db.is_host_unreachable.assert_not_called()


@pytest.mark.parametrize('timeout, target', [(0, 'primary'), (5, 'upstream')])
def test_cascade_respects_grace_period_on_first_failed_probe(recovery, timeout, target):
    recovery.config.stream_from = 'upstream'
    recovery.config.primary_unavailability_timeout = timeout
    recovery.db.is_host_unreachable.return_value = True
    recovery.zk.get_host_wal_receiver.return_value = WalReceiverInfo(status='streaming')

    recovery.return_to_cluster(ZkState(alive=True, lock_holder='primary'), DbState(role='replica'), 'replica')

    recovery.db.repoint_replica_to.assert_called_once_with(target)


def test_cascade_can_follow_upstream_during_election_but_needs_a_leader_to_rewind(recovery):
    recovery.config.stream_from = 'upstream'
    recovery.zk.get_host_wal_receiver.return_value = WalReceiverInfo(status='streaming')
    cluster = ZkState(alive=True)
    recovery.return_to_cluster(cluster, DbState(role='replica'), 'replica')
    recovery.db.repoint_replica_to.assert_called_once_with('upstream')

    recovery.zk.get_host_op.return_value = 'rewind'
    recovery.return_to_cluster(cluster, DbState(running=True), 'replica')
    recovery.db.stop_postgresql.assert_not_called()
    recovery.db.request_rewind.assert_not_called()


def test_streaming_requires_selected_receiver_and_sender(recovery):
    name = helpers.app_name_from_fqdn(helpers.get_hostname())
    recovery.zk.get_host_replics_info.return_value = [ReplicaInfo(application_name=name, state='streaming')]
    replica = DbState(wal_receiver=WalReceiverInfo(sender_host='another', status='streaming'))
    assert not recovery.streams_from(replica, 'primary')

    replica.wal_receiver.sender_host = 'primary'
    assert recovery.streams_from(replica, 'primary')
    recovery.zk.get_host_replics_info.return_value = [ReplicaInfo(application_name=name, state='catchup')]
    assert not recovery.streams_from(replica, 'primary')


def test_handoff_retries_start_after_successful_rewind(recovery):
    cluster = ZkState(alive=True, lock_holder='primary', timeline=2)
    recovery.rewind_after_handoff('primary', 2)
    recovery.return_to_cluster(cluster, DbState(), 'replica')
    recovery.db.request_rewind.assert_called_once_with('primary')
    recovery.db.request_postgresql_start.assert_not_called()

    recovery.db.poll_rewind.side_effect = ['running', 'succeeded']
    assert recovery.poll_rewind(cluster)
    recovery.zk.delete_host_op.assert_not_called()
    assert recovery.poll_rewind(cluster)
    recovery.zk.delete_host_op.assert_called_once_with()

    recovery.db.reset_wal_sources_stopped.return_value = True
    recovery.db.recovery_conf.return_value = 0
    recovery.db.request_postgresql_start.return_value = True
    recovery.return_to_cluster(cluster, DbState(), 'replica')
    recovery.db.postgresql_start_pending.return_value = True
    recovery.return_to_cluster(cluster, DbState(), 'replica')
    recovery.db.request_postgresql_start.assert_called_once()
    recovery.db.postgresql_start_pending.return_value = False
    recovery.return_to_cluster(cluster, DbState(), 'replica')
    assert recovery.db.request_postgresql_start.call_count == 2
    recovery.db.request_rewind.assert_called_once()


@pytest.mark.parametrize('leader', ['primary', 'other'])
def test_failed_rewind_only_requests_resetup_under_the_same_leader(recovery, tmp_path, leader):
    cluster = ZkState(alive=True, lock_holder='primary', timeline=2)
    recovery.rewind_after_handoff('primary', 2)
    recovery.return_to_cluster(cluster, DbState(), 'replica')
    recovery.db.request_rewind.assert_called_once_with('primary')
    recovery.db.poll_rewind.return_value = 'failed'
    assert recovery.poll_rewind(cluster)

    recovery.zk.get_current_lock_holder.return_value = leader
    recovery.return_to_cluster(cluster, DbState(), 'replica')
    assert rewind_flag_is_set(str(tmp_path)) == (leader == 'primary')
