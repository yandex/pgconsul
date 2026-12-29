from types import SimpleNamespace
from unittest.mock import Mock, call

import pytest

from src import helpers
from src.host_recovery import HostRecovery, read_restore_segment, rewind_flag_is_set
from src.pg import Postgres
from src.replication_manager import ReplicationManager
from src.slot_manager import ReplicationSlotManager
from src.types import DbState, ReplicaInfo, SwitchoverPrimaryInfo, WalReceiverInfo, ZkState
from src.zk import Zookeeper, ZookeeperException


@pytest.fixture
def recovery(tmp_path):
    config = SimpleNamespace(
        stream_from=None, primary_unavailability_timeout=5, primary_switch_disable_archive_restore=True,
        start_pooler=True, replication_slots_polling=False, recovery_timeout=60, max_rewind_retries=1, working_dir=str(tmp_path),
        restore_status_file='',
    )
    db = Mock(spec=Postgres)
    db.role = 'replica'
    db.is_host_unreachable.return_value = False
    db.is_postgresql_running.return_value = False
    db.get_configured_primary_fqdn.return_value = 'primary'
    db.repoint_replica_to.return_value = True
    db.check_recovery_point.return_value = (False, 200)
    db.get_replay_diff.return_value = 100
    db.startup_wal_segment.return_value = None
    db.recovery_conf.return_value = 0
    db.prepare_rewind_source.return_value = True
    db.reset_wal_sources_stopped.return_value = True
    db.start_postgresql.return_value = 0
    db.stop_postgresql.return_value = 0
    db.do_rewind.return_value = 0
    zk = Mock(spec_set=Zookeeper)
    zk.get_host_op.return_value = None
    zk.write_host_op.return_value = True
    zk.delete_host_op.return_value = True
    return HostRecovery(db, zk, config, Mock(spec=ReplicationManager), Mock(spec=ReplicationSlotManager), clock=Mock(return_value=0))


@pytest.fixture
def cluster():
    return ZkState(alive=True, lock_holder='primary', timeline=2)


@pytest.fixture
def replica():
    return DbState(role='replica', running=True, alive=True)


@pytest.mark.parametrize('scheduled', [False, True])
def test_ha_replica_preserves_quorum_membership_during_failover(recovery, replica, cluster, scheduled):
    cluster.lock_holder = None
    if scheduled:
        cluster.switchover = SwitchoverPrimaryInfo(hostname='primary', timeline=cluster.timeline)
        cluster.switchover_state = 'scheduled'

    recovery.tick(cluster, replica)

    recovery.replication_manager.leave_sync_group.assert_not_called()
    recovery.db.repoint_replica_to.assert_not_called()


def test_only_live_cascade_can_follow_its_source_without_a_leader(recovery, replica, cluster):
    cluster.lock_holder = None
    recovery.config.stream_from = 'upstream'
    recovery.zk.get_host_wal_receiver.return_value = WalReceiverInfo(status='streaming')

    recovery.tick(cluster, DbState())
    recovery.db.start_postgresql.assert_not_called()

    recovery.tick(cluster, replica)
    recovery.db.repoint_replica_to.assert_called_once_with('upstream')
    recovery.replication_manager.leave_sync_group.assert_not_called()


@pytest.mark.parametrize('candidate', [None, helpers.get_hostname()])
def test_switchover_without_another_target_leaves_replica_alone(recovery, replica, cluster, candidate):
    cluster.switchover = SwitchoverPrimaryInfo(hostname='primary')
    cluster.switchover_state = 'initiated'
    cluster.switchover_candidate = candidate

    recovery.tick(cluster, replica)

    recovery.db.repoint_replica_to.assert_not_called()
    recovery.replication_manager.leave_sync_group.assert_not_called()


@pytest.mark.parametrize('leader', ['primary', 'candidate'])
def test_switchover_follows_candidate_and_rechecks_source_afterwards(recovery, replica, cluster, leader):
    switching = ZkState(
        alive=True, lock_holder='primary', switchover=SwitchoverPrimaryInfo(hostname='primary'),
        switchover_candidate='candidate', switchover_state='initiated',
    )
    recovery.tick(switching, replica)
    recovery.db.repoint_replica_to.assert_called_once_with('candidate')
    recovery.db.stop_restoring_wal.assert_called_once_with()
    recovery.db.pgpooler.assert_not_called()

    recovery.db.get_configured_primary_fqdn.return_value = 'candidate'
    recovery.tick(switching, replica)
    recovery.db.repoint_replica_to.assert_called_once_with('candidate')
    recovery.db.check_recovery_point.assert_not_called()

    cluster.lock_holder = leader
    recovery.tick(cluster, replica)
    expected = [call('candidate')] if leader == 'candidate' else [call('candidate'), call('primary')]
    assert recovery.db.repoint_replica_to.call_args_list == expected
    recovery.db.ensure_restoring_wal.assert_called_once_with()


def test_reenable_receiver_only_after_successful_repoint(recovery, replica, cluster):
    replica.primary_fqdn = 'primary'
    cluster.failover_state = 'promoting'
    recovery.db.get_configured_primary_fqdn.return_value = None
    recovery.db.repoint_replica_to.side_effect = [False, True]

    recovery.tick(cluster, replica)
    recovery.clock.return_value = 100
    recovery.tick(cluster, replica)
    assert recovery.db.repoint_replica_to.call_args_list == [call('primary'), call('primary')]
    recovery.replication_manager.enter_sync_group.assert_not_called()
    recovery.db.ensure_pooler_started.assert_not_called()
    recovery.db.stop_postgresql.assert_not_called()


def test_cascade_keeps_grace_period_across_streaming_and_target_changes(recovery, replica, cluster):
    recovery.config.stream_from = 'upstream'
    recovery.zk.get_host_wal_receiver.return_value = WalReceiverInfo(status='streaming')
    recovery.db.is_host_unreachable.return_value = True
    replica.wal_receiver = WalReceiverInfo(sender_host='upstream', status='streaming')
    name = helpers.app_name_from_fqdn(helpers.get_hostname())
    recovery.zk.get_host_replics_info.return_value = [ReplicaInfo(application_name=name, state='streaming')]
    recovery.tick(cluster, replica)
    recovery.clock.return_value = 4
    recovery.tick(cluster, replica)
    assert recovery.db.ensure_pooler_started.call_count == 2
    assert recovery.slot_manager.handle_slots.call_count == 2

    recovery.db.get_configured_primary_fqdn.return_value = 'upstream'
    recovery.clock.return_value = 5
    recovery.tick(cluster, replica)
    recovery.clock.return_value = 6
    replica.wal_receiver = None
    recovery.db.get_configured_primary_fqdn.return_value = 'primary'
    recovery.tick(cluster, replica)
    recovery.db.is_host_unreachable.return_value = False
    recovery.tick(cluster, replica)
    assert recovery.db.repoint_replica_to.call_args_list == [call('primary'), call('upstream')]
    recovery.replication_manager.enter_sync_group.assert_not_called()
    recovery.replication_manager.leave_sync_group.assert_not_called()


@pytest.mark.parametrize('start_pooler', [True, False])
def test_streaming_requires_selected_receiver_and_sender(recovery, replica, cluster, start_pooler):
    recovery.config.start_pooler = start_pooler
    name = helpers.app_name_from_fqdn(helpers.get_hostname())
    recovery.zk.get_host_replics_info.return_value = [ReplicaInfo(application_name=name, state='streaming')]
    replica.wal_receiver = WalReceiverInfo(sender_host='another', status='streaming')
    recovery.tick(cluster, replica)
    recovery.replication_manager.leave_sync_group.assert_called_once_with()
    recovery.db.ensure_pooler_started.assert_not_called()

    replica.wal_receiver.sender_host = 'primary'
    recovery.tick(cluster, replica)
    recovery.replication_manager.enter_sync_group.assert_called_once_with()
    assert recovery.db.ensure_pooler_started.called == start_pooler
    recovery.slot_manager.handle_slots.assert_called_once_with()

    recovery.zk.get_host_replics_info.return_value = [ReplicaInfo(application_name=name, state='catchup')]
    recovery.tick(cluster, replica)
    assert recovery.replication_manager.leave_sync_group.call_count == 2
    recovery.slot_manager.handle_slots.assert_called_once_with()


def test_non_streaming_replica_leaves_sync_group_before_recovery_can_fail(recovery, replica, cluster):
    recovery.zk.get_host_op.side_effect = ZookeeperException('connection lost')
    with pytest.raises(ZookeeperException):
        recovery.tick(cluster, replica)
    recovery.replication_manager.leave_sync_group.assert_called_once_with()
    recovery.replication_manager.enter_sync_group.assert_not_called()
    recovery.db.ensure_pooler_started.assert_not_called()


@pytest.mark.parametrize('stream_from', [None, 'upstream'])
def test_streaming_from_switchover_candidate_preserves_quorum(recovery, replica, cluster, stream_from):
    recovery.config.stream_from = stream_from
    cluster.switchover = SwitchoverPrimaryInfo(hostname='primary')
    cluster.switchover_state = 'initiated'
    cluster.switchover_candidate = 'candidate'
    replica.wal_receiver = WalReceiverInfo(sender_host='candidate', status='streaming')
    name = helpers.app_name_from_fqdn(helpers.get_hostname())
    recovery.zk.get_host_replics_info.return_value = [ReplicaInfo(application_name=name, state='streaming')]

    recovery.tick(cluster, replica)

    recovery.db.stop_restoring_wal.assert_called_once_with()
    recovery.replication_manager.enter_sync_group.assert_not_called()
    recovery.replication_manager.leave_sync_group.assert_not_called()
    assert recovery.db.ensure_pooler_started.called == bool(stream_from)
    assert recovery.slot_manager.handle_slots.called == bool(stream_from)


def test_confirmed_divergence_does_not_wait_for_timeout_or_larger_source_lsn(recovery, cluster, replica):
    recovery.db.check_recovery_point.return_value = (True, 50)
    recovery.tick(cluster, replica)
    recovery.db.stop_postgresql.assert_called_once()
    recovery.db.do_rewind.assert_not_called()

    recovery.tick(cluster, DbState())
    recovery.db.do_rewind.assert_called_once_with('primary')


@pytest.mark.parametrize('diverged', [True, False])
def test_rebuild_after_rewind_is_immediate_only_on_divergence(recovery, cluster, replica, tmp_path, diverged):
    recovery.rewind_after_handoff('primary', 2)
    recovery.tick(cluster, DbState())
    recovery.tick(cluster, DbState())
    recovery.db.start_postgresql.assert_called_once()

    recovery.db.check_recovery_point.return_value = (diverged, 200)
    recovery.tick(cluster, replica)
    if not diverged:
        recovery.clock.return_value = 59
        recovery.tick(cluster, replica)
        recovery.db.stop_postgresql.assert_not_called()
        recovery.clock.return_value = 60
        recovery.tick(cluster, replica)

    recovery.db.stop_postgresql.assert_called_once()
    recovery.tick(cluster, DbState())
    assert rewind_flag_is_set(str(tmp_path))
    recovery.db.do_rewind.assert_called_once_with('primary')


def test_read_restore_segment(tmp_path):
    status = tmp_path / 'wal-fetch.status'
    assert read_restore_segment(str(status)) is None
    for data in (b'', b'00000002.history\n', b'0000000100000000000000ZZ', b'\xff' * 24):
        status.write_bytes(data)
        assert read_restore_segment(str(status)) is None
    status.write_text('00000001000000000000007C\n')
    assert read_restore_segment(str(status)) == '00000001000000000000007C'
    status.write_text('00000001000000000000007C 12\n')
    assert read_restore_segment(str(status)) == '00000001000000000000007C'
    status.write_text('00000001000000000000007C 1')
    assert read_restore_segment(str(status)) is None


@pytest.mark.parametrize('stop_exit_code', [0, 1])
def test_archive_retries_without_progress_lead_to_rebuild_not_rewind(recovery, cluster, replica, tmp_path, stop_exit_code):
    status = tmp_path / 'wal-fetch.status'
    recovery.config.restore_status_file = str(status)
    status.write_text('00000001000000000000007C 1\n')
    recovery.db.stop_postgresql.return_value = stop_exit_code
    recovery.tick(cluster, replica)
    status.write_text('00000001000000000000007C 2\n')
    recovery.clock.return_value = 59
    recovery.tick(cluster, replica)
    recovery.db.stop_postgresql.assert_not_called()
    recovery.clock.return_value = 60
    recovery.tick(cluster, replica)
    recovery.db.stop_postgresql.assert_called_once()
    assert not rewind_flag_is_set(str(tmp_path))
    recovery.tick(cluster, DbState())
    assert rewind_flag_is_set(str(tmp_path))
    recovery.db.do_rewind.assert_not_called()


@pytest.mark.parametrize('progress', ['replay', 'restore', 'startup', 'startup_restore'])
def test_wal_progress_restarts_the_timeout(recovery, cluster, replica, progress, tmp_path):
    if progress in ('startup', 'startup_restore'):
        replica = DbState(running=True, connection_timed_out=True)
    status = tmp_path / 'wal-fetch.status'
    recovery.config.restore_status_file = str(status)
    status.write_text('00000001000000000000007C 3\n')
    recovery.tick(cluster, replica)
    if progress == 'replay':
        recovery.db.get_replay_diff.return_value = 105
    elif progress == 'startup':
        recovery.db.startup_wal_segment.return_value = 'segment2'
    else:
        status.write_text('00000001000000000000007D 1\n')
    recovery.clock.return_value = 15
    recovery.tick(cluster, replica)
    recovery.clock.return_value = 74
    recovery.tick(cluster, replica)
    recovery.db.stop_postgresql.assert_not_called()
    recovery.clock.return_value = 75
    recovery.tick(cluster, replica)
    recovery.db.stop_postgresql.assert_called_once()


@pytest.mark.parametrize('source_lsn', [None, 99, 100])
def test_no_rebuild_without_evidence_of_missing_wal(recovery, cluster, replica, source_lsn):
    recovery.db.check_recovery_point.return_value = (False, source_lsn)
    recovery.tick(cluster, replica)
    recovery.clock.return_value = 60
    recovery.tick(cluster, replica)
    recovery.db.stop_postgresql.assert_not_called()


def test_startup_stall_gets_one_rewind_and_a_fresh_timeout(recovery, cluster, tmp_path):
    status = tmp_path / 'wal-fetch.status'
    status.write_text('00000001000000000000007C\n')
    recovery.config.restore_status_file = str(status)
    startup = DbState(running=True, connection_timed_out=True)
    recovery.tick(cluster, startup)
    recovery.clock.return_value = 60
    recovery.tick(cluster, startup)
    recovery.db.stop_postgresql.assert_called_once()
    recovery.tick(cluster, DbState())
    recovery.db.do_rewind.assert_called_once_with('primary')
    recovery.zk.delete_host_op.assert_not_called()
    recovery.db.start_postgresql.assert_not_called()

    recovery.clock.return_value = 150
    recovery.tick(cluster, DbState())
    recovery.zk.delete_host_op.assert_called_once()
    recovery.db.start_postgresql.assert_called_once()

    recovery.clock.return_value = 209
    recovery.tick(cluster, startup)
    recovery.db.stop_postgresql.assert_called_once()
    recovery.clock.return_value = 210
    recovery.tick(cluster, startup)
    assert recovery.db.stop_postgresql.call_count == 2
    recovery.tick(cluster, DbState())
    assert rewind_flag_is_set(str(tmp_path))
    recovery.db.do_rewind.assert_called_once()


@pytest.mark.parametrize('restart', [False, True])
def test_rewind_keeps_crash_marker_until_standby_is_ready(recovery, cluster, restart):
    if restart:
        recovery.zk.get_host_op.return_value = 'rewind'
    else:
        recovery.rewind_after_handoff('primary', 2)
    recovery.tick(cluster, DbState())
    recovery.zk.write_host_op.assert_called_once_with('rewind', helpers.get_hostname())
    recovery.db.do_rewind.assert_called_once_with('primary')
    recovery.db.recovery_conf.return_value = 1
    recovery.tick(cluster, DbState())
    recovery.zk.delete_host_op.assert_not_called()
    recovery.db.start_postgresql.assert_not_called()

    recovery.db.recovery_conf.return_value = 0
    recovery.zk.delete_host_op.return_value = False
    recovery.tick(cluster, DbState())
    recovery.db.start_postgresql.assert_not_called()
    recovery.zk.delete_host_op.return_value = True
    recovery.tick(cluster, DbState())
    recovery.db.start_postgresql.assert_called_once()
    recovery.db.do_rewind.assert_called_once()


@pytest.mark.parametrize('leader, timeline, failover, resetup', [
    ('primary', 2, None, True),
    ('other', 2, None, False),
    ('primary', 3, None, False),
    ('primary', 2, 'promoting', False),
])
def test_failed_rewind_only_requests_resetup_under_the_same_leader(recovery, cluster, tmp_path, leader, timeline, failover, resetup):
    recovery.db.do_rewind.return_value = 1
    recovery.rewind_after_handoff('primary', 2)
    recovery.tick(cluster, DbState())
    recovery.db.do_rewind.assert_called_once_with('primary')

    recovery.zk.get_host_op.return_value = 'rewind'
    next_cluster = ZkState(alive=True, lock_holder=leader, timeline=timeline, failover_state=failover)
    recovery.tick(next_cluster, DbState())
    assert rewind_flag_is_set(str(tmp_path)) == resetup


def test_rewind_retry_limit_does_not_carry_over_to_new_timeline(recovery, cluster, tmp_path):
    recovery.db.do_rewind.side_effect = [1, 0]
    recovery.rewind_after_handoff('primary', 2)
    recovery.tick(cluster, DbState())

    cluster.timeline = 3
    recovery.zk.get_host_op.return_value = 'rewind'
    recovery.tick(cluster, DbState())
    assert recovery.db.do_rewind.call_args_list == [call('primary'), call('primary')]
    assert not rewind_flag_is_set(str(tmp_path))


@pytest.mark.parametrize('stop_exit_code', [0, 1])
@pytest.mark.parametrize('sql_available', [True, False])
def test_recovery_continues_if_streaming_resumes_after_stop(recovery, replica, cluster, stop_exit_code, sql_available, tmp_path):
    recovery.db.stop_postgresql.return_value = stop_exit_code
    stalled = replica if sql_available else DbState(running=True, connection_timed_out=True)
    recovery.tick(cluster, stalled)
    recovery.clock.return_value = 60
    recovery.tick(cluster, stalled)
    recovery.db.stop_postgresql.assert_called_once()

    replica.wal_receiver = WalReceiverInfo(sender_host='primary', status='streaming')
    name = helpers.app_name_from_fqdn(helpers.get_hostname())
    recovery.zk.get_host_replics_info.return_value = [ReplicaInfo(application_name=name, state='streaming')]
    recovery.tick(cluster, replica)
    recovery.replication_manager.enter_sync_group.assert_not_called()
    assert recovery.db.stop_postgresql.call_count == 2
    recovery.db.do_rewind.assert_not_called()
    assert not rewind_flag_is_set(str(tmp_path))

    recovery.tick(cluster, DbState())
    if sql_available:
        assert rewind_flag_is_set(str(tmp_path))
        recovery.db.do_rewind.assert_not_called()
    else:
        recovery.db.do_rewind.assert_called_once_with('primary')
        assert not rewind_flag_is_set(str(tmp_path))


@pytest.mark.parametrize('leader, timeline, upstream_streaming', [
    ('winner', 2, True),
    ('primary', 3, True),
    ('primary', 2, False),
])
def test_source_or_leadership_change_cancels_pending_rebuild(recovery, replica, cluster, leader, timeline, upstream_streaming, tmp_path):
    recovery.config.stream_from = 'upstream'
    recovery.zk.get_host_wal_receiver.return_value = WalReceiverInfo(status='streaming')
    recovery.db.get_configured_primary_fqdn.return_value = 'upstream'
    recovery.tick(cluster, replica)
    recovery.clock.return_value = 60
    recovery.tick(cluster, replica)
    recovery.db.stop_postgresql.assert_called_once()

    cluster.lock_holder = leader
    cluster.timeline = timeline
    if not upstream_streaming:
        recovery.zk.get_host_wal_receiver.return_value = None
    recovery.tick(cluster, DbState())

    recovery.db.recovery_conf.assert_called_once_with('create', 'upstream' if upstream_streaming else leader)
    recovery.db.start_postgresql.assert_called_once()
    recovery.db.do_rewind.assert_not_called()
    assert not rewind_flag_is_set(str(tmp_path))


@pytest.mark.parametrize('leader, timeline', [('winner', 2), ('primary', 3)])
def test_leadership_change_invalidates_completed_rewind_before_start(recovery, cluster, leader, timeline):
    recovery.rewind_after_handoff('primary', 2)
    recovery.tick(cluster, DbState())
    cluster.lock_holder = leader
    cluster.timeline = timeline
    recovery.zk.get_host_op.return_value = 'rewind'

    recovery.tick(cluster, DbState())

    recovery.zk.delete_host_op.assert_not_called()
    recovery.db.start_postgresql.assert_not_called()
    assert recovery.db.do_rewind.call_args_list == [call('primary'), call(leader)]


@pytest.mark.parametrize('transition', ['failover', 'switchover'])
def test_rewound_host_waits_for_stable_leader_before_start(recovery, cluster, transition):
    recovery.rewind_after_handoff('primary', 2)
    recovery.tick(cluster, DbState())
    recovery.zk.get_host_op.return_value = 'rewind'
    if transition == 'failover':
        cluster.failover_state = 'promoting'
    else:
        cluster.switchover = SwitchoverPrimaryInfo(hostname='primary')
        cluster.switchover_state = 'initiated'
        cluster.switchover_candidate = 'candidate'

    recovery.tick(cluster, DbState())

    recovery.db.do_rewind.assert_called_once_with('primary')
    recovery.zk.delete_host_op.assert_not_called()
    recovery.db.start_postgresql.assert_not_called()


@pytest.mark.parametrize('start_exit_code', [0, 1])
def test_repeated_start_attempts_do_not_extend_the_timeout(recovery, cluster, tmp_path, start_exit_code):
    recovery.db.start_postgresql.return_value = start_exit_code
    stopped = DbState()
    for now in (0, 30, 60):
        recovery.clock.return_value = now
        recovery.tick(cluster, stopped)
    assert recovery.db.start_postgresql.call_count == 2
    recovery.db.do_rewind.assert_called_once_with('primary')

    for now in (61, 121, 122):
        recovery.clock.return_value = now
        recovery.tick(cluster, stopped)
    assert recovery.db.start_postgresql.call_count == 4
    recovery.db.do_rewind.assert_called_once()
    assert not rewind_flag_is_set(str(tmp_path))


def test_stopped_side_replica_respects_archive_restriction(recovery, cluster):
    cluster.switchover = SwitchoverPrimaryInfo(hostname='primary')
    cluster.switchover_state = 'initiated'
    cluster.switchover_candidate = 'candidate'
    recovery.tick(cluster, DbState())
    recovery.db.recovery_conf.assert_called_once_with('create', 'candidate')
    recovery.db.reset_wal_sources_stopped.assert_called_once_with(disable_restore=True)
    recovery.db.start_postgresql.assert_called_once()


def test_unreachable_source_postpones_rebuild(recovery, cluster, replica):
    recovery.tick(cluster, replica)
    recovery.clock.return_value = 60
    recovery.db.is_host_unreachable.return_value = True
    recovery.tick(cluster, replica)
    recovery.clock.return_value = 90
    recovery.db.is_host_unreachable.return_value = False
    recovery.tick(cluster, replica)
    recovery.db.stop_postgresql.assert_not_called()
    recovery.clock.return_value = 150
    recovery.tick(cluster, replica)
    recovery.db.stop_postgresql.assert_called_once()
