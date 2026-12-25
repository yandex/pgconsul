from types import SimpleNamespace
from unittest.mock import Mock, call

import pytest

from src import helpers
from src.host_recovery import HostRecovery, rewind_flag_is_set
from src.pg import Postgres
from src.types import DbState, ReplicaInfo, SwitchoverPrimaryInfo, WalReceiverInfo, ZkState
from src.zk import Zookeeper


@pytest.fixture
def recovery(tmp_path):
    config = SimpleNamespace(
        stream_from=None, primary_unavailability_timeout=5, primary_switch_disable_archive_restore=True,
        replication_slots_polling=False, recovery_timeout=60, max_rewind_retries=1, working_dir=str(tmp_path),
    )
    db = Mock(spec=Postgres)
    db.role = 'replica'
    db.is_host_unreachable.return_value = False
    db.is_postgresql_running.return_value = False
    db.postgresql_start_pending.return_value = False
    db.get_configured_primary_fqdn.return_value = 'primary'
    db.repoint_replica_to.return_value = True
    db.check_recovery_point.return_value = (False, 200)
    db.replay_lsn.return_value = 100
    db.startup_wal_segment.return_value = None
    db.archive_restore_status.return_value = None
    db.recovery_conf.return_value = 0
    db.prepare_rewind_source.return_value = True
    db.reset_wal_sources_stopped.return_value = True
    db.request_postgresql_start.return_value = True
    db.request_postgresql_stop.return_value = True
    zk = Mock(spec_set=Zookeeper)
    zk.get_host_op.return_value = None
    zk.write_host_op.return_value = True
    zk.delete_host_op.return_value = True
    zk.get_current_lock_holder.return_value = 'primary'
    zk.get_timeline.return_value = 2
    zk.get_switchover_snapshot.return_value = ZkState()
    zk.get_failover_state.return_value = None
    return HostRecovery(db, zk, config, clock=Mock(return_value=0))


@pytest.fixture
def cluster():
    return ZkState(alive=True, lock_holder='primary', timeline=2)


@pytest.fixture
def replica():
    return DbState(role='replica', running=True, alive=True)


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
    recovery.db.ensure_restoring_wal.assert_called_once_with(monitor=False)


def test_reenable_receiver_only_after_successful_repoint(recovery, replica, cluster):
    replica.primary_fqdn = 'primary'
    cluster.failover_state = 'promoting'
    recovery.db.get_configured_primary_fqdn.return_value = None
    recovery.db.repoint_replica_to.side_effect = [None, True]

    assert not recovery.tick(cluster, replica)
    recovery.clock.return_value = 100
    assert not recovery.tick(cluster, replica)
    assert recovery.db.repoint_replica_to.call_args_list == [call('primary'), call('primary')]
    recovery.db.request_postgresql_stop.assert_not_called()


def test_cascade_keeps_grace_period_across_streaming_and_target_changes(recovery, replica, cluster):
    recovery.config.stream_from = 'upstream'
    recovery.zk.get_host_wal_receiver.return_value = WalReceiverInfo(status='streaming')
    recovery.db.is_host_unreachable.return_value = True
    replica.wal_receiver = WalReceiverInfo(sender_host='upstream', status='streaming')
    name = helpers.app_name_from_fqdn(helpers.get_hostname())
    recovery.zk.get_host_replics_info.return_value = [ReplicaInfo(application_name=name, state='streaming')]
    assert recovery.tick(cluster, replica)
    recovery.clock.return_value = 4
    assert recovery.tick(cluster, replica)

    recovery.db.get_configured_primary_fqdn.return_value = 'upstream'
    recovery.clock.return_value = 5
    assert not recovery.tick(cluster, replica)
    recovery.clock.return_value = 6
    replica.wal_receiver = None
    recovery.db.get_configured_primary_fqdn.return_value = 'primary'
    recovery.tick(cluster, replica)
    recovery.db.is_host_unreachable.return_value = False
    recovery.tick(cluster, replica)
    assert recovery.db.repoint_replica_to.call_args_list == [call('primary'), call('upstream')]


def test_streaming_requires_selected_receiver_and_sender(recovery):
    name = helpers.app_name_from_fqdn(helpers.get_hostname())
    recovery.zk.get_host_replics_info.return_value = [ReplicaInfo(application_name=name, state='streaming')]
    replica = DbState(wal_receiver=WalReceiverInfo(sender_host='another', status='streaming'))
    assert not recovery.streams_from(replica, 'primary')

    replica.wal_receiver.sender_host = 'primary'
    assert recovery.streams_from(replica, 'primary')
    recovery.zk.get_host_replics_info.return_value = [ReplicaInfo(application_name=name, state='catchup')]
    assert not recovery.streams_from(replica, 'primary')


def test_confirmed_divergence_does_not_wait_for_timeout_or_larger_source_lsn(recovery, cluster, replica):
    recovery.db.check_recovery_point.return_value = (True, 50)
    recovery.tick(cluster, replica)
    recovery.db.request_postgresql_stop.assert_called_once()
    recovery.db.request_rewind.assert_not_called()

    recovery.tick(cluster, DbState())
    recovery.db.request_rewind.assert_called_once_with('primary')


def test_archive_retries_without_progress_lead_to_rebuild_not_rewind(recovery, cluster, replica, tmp_path):
    recovery.tick(cluster, replica)
    recovery.db.ensure_restoring_wal.assert_called_once_with(monitor=False)
    recovery.clock.return_value = 30
    recovery.tick(cluster, replica)
    recovery.db.ensure_restoring_wal.assert_called_with(monitor=True)

    recovery.db.archive_restore_status.return_value = ('segment', 1)
    recovery.clock.return_value = 31
    recovery.tick(cluster, replica)
    recovery.clock.return_value = 60
    recovery.tick(cluster, replica)
    recovery.db.request_postgresql_stop.assert_not_called()
    recovery.db.archive_restore_status.return_value = ('segment', 2)
    recovery.tick(cluster, replica)
    recovery.db.request_postgresql_stop.assert_called_once()
    assert not rewind_flag_is_set(str(tmp_path))
    recovery.tick(cluster, DbState())
    assert rewind_flag_is_set(str(tmp_path))
    recovery.db.request_rewind.assert_not_called()


@pytest.mark.parametrize('progress', ['replay', 'restore', 'startup'])
def test_wal_progress_restarts_the_timeout(recovery, cluster, replica, progress):
    if progress == 'startup':
        replica = DbState(running=True, connection_timed_out=True)
    recovery.tick(cluster, replica)
    recovery.clock.return_value = 30
    recovery.tick(cluster, replica)
    recovery.db.archive_restore_status.return_value = ('segment1', 1)
    recovery.clock.return_value = 31
    recovery.tick(cluster, replica)
    recovery.db.archive_restore_status.return_value = ('segment2' if progress == 'restore' else 'segment1', 2)
    if progress == 'replay':
        recovery.db.replay_lsn.return_value = 105
    if progress == 'startup':
        recovery.db.startup_wal_segment.return_value = 'segment2'
    recovery.clock.return_value = 59
    recovery.tick(cluster, replica)
    recovery.clock.return_value = 61
    recovery.tick(cluster, replica)
    recovery.db.request_postgresql_stop.assert_not_called()
    if progress == 'startup':
        recovery.db.replay_lsn.assert_not_called()
        recovery.db.set_restore_monitor.assert_called_with(False)
    else:
        recovery.db.ensure_restoring_wal.assert_called_with(monitor=False)


@pytest.mark.parametrize('source_lsn', [None, 99, 100])
def test_no_rebuild_without_evidence_of_missing_wal(recovery, cluster, replica, source_lsn):
    recovery.db.check_recovery_point.return_value = (False, source_lsn)
    recovery.tick(cluster, replica)
    recovery.clock.return_value = 60
    recovery.tick(cluster, replica)
    recovery.db.request_postgresql_stop.assert_not_called()


def test_startup_stall_gets_one_rewind_and_a_fresh_timeout(recovery, cluster, tmp_path):
    startup = DbState(running=True, connection_timed_out=True)
    recovery.tick(cluster, startup)
    recovery.clock.return_value = 60
    recovery.tick(cluster, startup)
    recovery.db.request_postgresql_stop.assert_called_once()
    recovery.tick(cluster, DbState())
    recovery.db.request_rewind.assert_called_once_with('primary')
    recovery.clock.return_value = 150
    recovery.tick(cluster, DbState(), rewind='succeeded')
    recovery.zk.delete_host_op.assert_not_called()
    recovery.tick(cluster, DbState())
    recovery.zk.delete_host_op.assert_called_once()
    recovery.db.request_postgresql_start.assert_called_once()

    recovery.clock.return_value = 209
    recovery.tick(cluster, startup)
    recovery.db.request_postgresql_stop.assert_called_once()
    recovery.clock.return_value = 210
    recovery.tick(cluster, startup)
    assert recovery.db.request_postgresql_stop.call_count == 2
    recovery.tick(cluster, DbState())
    assert rewind_flag_is_set(str(tmp_path))
    recovery.db.request_rewind.assert_called_once()


def test_handoff_keeps_crash_marker_until_standby_is_ready(recovery, cluster):
    recovery.rewind_after_handoff('primary', 2)
    recovery.tick(cluster, DbState())
    recovery.db.request_rewind.assert_called_once_with('primary')
    recovery.tick(cluster, DbState(), rewind='running')
    recovery.tick(cluster, DbState(), rewind='succeeded')
    recovery.db.recovery_conf.return_value = 1
    recovery.tick(cluster, DbState())
    recovery.zk.delete_host_op.assert_not_called()
    recovery.db.request_postgresql_start.assert_not_called()

    recovery.db.recovery_conf.return_value = 0
    recovery.zk.delete_host_op.return_value = False
    recovery.tick(cluster, DbState())
    recovery.db.request_postgresql_start.assert_not_called()
    recovery.zk.delete_host_op.return_value = True
    recovery.tick(cluster, DbState())
    recovery.db.postgresql_start_pending.return_value = True
    recovery.tick(cluster, DbState())
    recovery.db.request_postgresql_start.assert_called_once()
    recovery.db.request_rewind.assert_called_once()


@pytest.mark.parametrize('leader', ['primary', 'other'])
def test_failed_rewind_only_requests_resetup_under_the_same_leader(recovery, cluster, tmp_path, leader):
    recovery.rewind_after_handoff('primary', 2)
    recovery.tick(cluster, DbState())
    recovery.db.request_rewind.assert_called_once_with('primary')
    recovery.tick(cluster, DbState(), rewind='failed')

    recovery.zk.get_current_lock_holder.return_value = leader
    recovery.tick(cluster, DbState())
    assert rewind_flag_is_set(str(tmp_path)) == (leader == 'primary')


@pytest.mark.parametrize('stop_launched', [True, False])
@pytest.mark.parametrize('sql_available', [True, False])
def test_recheck_progress_if_postgres_is_still_available_after_stop(recovery, replica, cluster, stop_launched, sql_available, tmp_path):
    recovery.db.request_postgresql_stop.return_value = stop_launched
    stalled = replica if sql_available else DbState(running=True, connection_timed_out=True)
    recovery.tick(cluster, stalled)
    recovery.clock.return_value = 60
    recovery.tick(cluster, stalled)
    recovery.db.request_postgresql_stop.assert_called_once()

    replica.wal_receiver = WalReceiverInfo(sender_host='primary', status='streaming')
    name = helpers.app_name_from_fqdn(helpers.get_hostname())
    recovery.zk.get_host_replics_info.return_value = [ReplicaInfo(application_name=name, state='streaming')]
    assert recovery.tick(cluster, replica)
    recovery.db.request_postgresql_stop.assert_called_once()
    assert not rewind_flag_is_set(str(tmp_path))


def test_changed_leader_invalidates_completed_rewind_before_start(recovery, cluster):
    recovery.rewind_after_handoff('primary', 2)
    recovery.tick(cluster, DbState())
    cluster.lock_holder = 'winner'
    cluster.timeline = 3
    recovery.tick(cluster, DbState(), rewind='succeeded')
    recovery.zk.get_host_op.return_value = 'rewind'
    recovery.zk.get_current_lock_holder.return_value = 'winner'
    recovery.zk.get_timeline.return_value = 3

    recovery.tick(cluster, DbState())

    recovery.zk.delete_host_op.assert_not_called()
    recovery.db.request_postgresql_start.assert_not_called()
    assert recovery.db.request_rewind.call_args_list == [call('primary'), call('winner')]


def test_short_lived_pg_start_commands_do_not_restart_the_timeout(recovery, cluster, tmp_path):
    stopped = DbState()
    for now in (0, 30, 60):
        recovery.clock.return_value = now
        recovery.tick(cluster, stopped)
    assert recovery.db.request_postgresql_start.call_count == 2
    recovery.db.request_rewind.assert_called_once_with('primary')

    recovery.tick(cluster, stopped, rewind='succeeded')
    for now in (61, 121, 122):
        recovery.clock.return_value = now
        recovery.tick(cluster, stopped)
    assert recovery.db.request_postgresql_start.call_count == 4
    recovery.db.request_rewind.assert_called_once()
    assert not rewind_flag_is_set(str(tmp_path))


def test_failed_service_launch_does_not_trigger_rewind(recovery, cluster):
    recovery.db.request_postgresql_start.return_value = False
    recovery.tick(cluster, DbState())
    recovery.clock.return_value = 61
    recovery.tick(cluster, DbState())
    assert recovery.db.request_postgresql_start.call_count == 2
    recovery.db.request_rewind.assert_not_called()


def test_stopped_side_replica_respects_archive_restriction(recovery, cluster):
    cluster.switchover = SwitchoverPrimaryInfo(hostname='primary')
    cluster.switchover_state = 'initiated'
    cluster.switchover_candidate = 'candidate'
    recovery.tick(cluster, DbState())
    recovery.db.recovery_conf.assert_called_once_with('create', 'candidate')
    recovery.db.reset_wal_sources_stopped.assert_called_once_with(disable_restore=True)
    recovery.db.request_postgresql_start.assert_called_once()


def test_unreachable_source_postpones_rebuild(recovery, cluster, replica):
    recovery.tick(cluster, replica)
    recovery.clock.return_value = 60
    recovery.db.is_host_unreachable.return_value = True
    recovery.tick(cluster, replica)
    recovery.clock.return_value = 90
    recovery.db.is_host_unreachable.return_value = False
    recovery.tick(cluster, replica)
    recovery.db.request_postgresql_stop.assert_not_called()
    recovery.clock.return_value = 150
    recovery.tick(cluster, replica)
    recovery.db.request_postgresql_stop.assert_called_once()
