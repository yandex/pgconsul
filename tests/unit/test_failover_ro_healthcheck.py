"""Failover startup uses the replicas' published primary healthchecks."""

import time
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import MagicMock

from src.cluster_state import ClusterState, Operation, WriteConfiguration
from src.failover import Failover
from src.pg import Postgres
from src.timings import TimingTracker
from src.types import DbState
from src.zk import Zookeeper


def make_failover(reports):
    db = MagicMock(spec=Postgres)
    db.is_host_unreachable.return_value = True
    zk = MagicMock(spec=Zookeeper)
    zk.FAILOVER_MANAGER_LOCK_PATH = 'failover_manager'
    zk.get_last_primary_availability_time.return_value = 0.0
    zk.is_host_alive.return_value = False
    zk.get_host_primary_ro_healthcheck.side_effect = reports.get
    zk.write_host_primary_ro_healthcheck.side_effect = lambda host, report: reports.__setitem__(host, report) or True
    zk.try_acquire_lock.return_value = True
    zk.cas_cluster_state.return_value = True
    config = SimpleNamespace(autofailover=True, primary_unavailability_timeout=0, election_timeout=5, min_failover_timeout=0, iteration_timeout=1)
    return Failover(db, zk, config, MagicMock(spec=TimingTracker)), db, zk


def test_read_quorum_of_failed_healthchecks_can_start_failover():
    state = replace(ClusterState.initial('p', 1, {'p', 'a', 'b', 'c'}), version=1)
    reports = {'b': {'state_id': state.state_id, 'primary': 'p', 'timeline': 1, 'unreachable': True, 'unreachable_for': 30.0, 'checked_at': time.time()}}
    failover, _, zk = make_failover(reports)

    failover.tick(state, DbState(role='replica'), 'a')

    next_state = zk.cas_cluster_state.call_args.args[1]
    assert next_state.operation.kind == 'failover'
    assert next_state.operation.phase == 'voting'
    assert next_state.operation.electorate == ('a', 'b', 'c')
    assert reports['a']['unreachable'] is True


def test_missing_read_quorum_does_not_start_failover():
    failover, _, zk = make_failover({})
    state = replace(ClusterState.initial('p', 1, {'p', 'a', 'b', 'c'}), version=1)

    failover.tick(state, DbState(role='replica'), 'a')

    zk.try_acquire_lock.assert_not_called()
    zk.cas_cluster_state.assert_not_called()


def test_stale_healthcheck_does_not_count_toward_read_quorum():
    state = replace(ClusterState.initial('p', 1, {'p', 'a', 'b', 'c'}), version=1)
    reports = {'b': {'state_id': state.state_id, 'primary': 'p', 'timeline': 1, 'unreachable': True, 'unreachable_for': 30.0, 'checked_at': time.time() - 10}}
    failover, _, zk = make_failover(reports)

    failover.tick(state, DbState(role='replica'), 'a')

    zk.try_acquire_lock.assert_not_called()
    zk.cas_cluster_state.assert_not_called()


def test_each_write_configuration_needs_its_own_read_quorum():
    state = replace(
        ClusterState.initial('p', 1, {'p', 'a', 'b', 'c'}),
        operation=Operation('durability_transition', 'in_progress'),
        possible_write_configurations=(
            WriteConfiguration(1, 'p', ('a', 'b', 'c', 'p')),
            WriteConfiguration(1, 'p', ('a', 'd', 'e', 'p')),
        ),
        version=1,
    )
    reports = {'b': {'state_id': state.state_id, 'primary': 'p', 'timeline': 1, 'unreachable': True, 'unreachable_for': 30.0, 'checked_at': time.time()}}
    failover, _, zk = make_failover(reports)

    failover.tick(state, DbState(role='replica'), 'a')

    zk.try_acquire_lock.assert_not_called()
    zk.cas_cluster_state.assert_not_called()


def test_voting_does_not_repeat_primary_healthcheck():
    failover, db, zk = make_failover({})
    state = replace(
        ClusterState.initial('p', 1, {'p', 'a', 'b', 'c'}),
        operation=Operation('failover', 'voting', previous_primary='p', electorate=('a', 'b', 'c'), deadline=0),
        version=1,
    )
    zk.get_failover_vote.return_value = {'state_id': state.state_id, 'valid': True}
    zk.try_acquire_lock.return_value = False

    failover.tick(state, DbState(role='replica'), 'a')

    db.is_host_unreachable.assert_not_called()
    zk.write_host_primary_ro_healthcheck.assert_not_called()
