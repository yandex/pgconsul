"""Single-timeline failover election over persistent cluster state."""

import logging
import time
from dataclasses import replace
from typing import Any

from . import helpers
from .cluster_state import ClusterState, Operation, WriteConfiguration
from .durability import ssn_for
from .pg import Postgres
from .timings import TimingTracker
from .types import DbState, FailoverParticipant, FailoverVote, PrimaryROHealthcheck
from .zk import Zookeeper


class Failover:
    def __init__(self, db: Postgres, zk: Zookeeper, config: Any, timings: TimingTracker):
        self.db = db
        self.zk = zk
        self.config = config
        self.timings = timings
        self._ro_healthcheck_target: tuple[str, int] | None = None
        self._ro_unreachable_since_monotonic: float | None = None

    @staticmethod
    def electorate(state: ClusterState) -> set[str]:
        return {host for configuration in state.possible_write_configurations for host in configuration.replicas}

    def tick(self, state: ClusterState, db_state: DbState, hostname: str) -> None:
        operation = state.operation
        if operation.kind == 'failover':
            if db_state.role is None:
                self.zk.release_if_hold(self.zk.FAILOVER_MANAGER_LOCK_PATH)
                return
            if operation.phase == 'voting':
                if db_state.role == 'primary' and hostname == state.desired_primary:
                    fresh = self.zk.get_cluster_state()
                    if fresh is not None and fresh.state_id == state.state_id:
                        self.db.ensure_pooler_started()
                self._vote(state, db_state, hostname)
                if hostname in operation.electorate and db_state.role == 'replica':
                    self._coordinate_voting(state)
            elif operation.phase == 'promoting':
                self._promote(state, db_state, hostname)
                if hostname in operation.electorate and db_state.role in ('replica', 'primary'):
                    self._coordinate_promotion(state)
            return
        if db_state.role != 'replica':
            return
        self.zk.release_if_hold(self.zk.FAILOVER_MANAGER_LOCK_PATH)
        if hostname in self.electorate(state) and not self._publish_primary_ro_healthcheck(state, hostname):
            return
        if self.config.autofailover:
            self._maybe_start(state, hostname)

    def _publish_primary_ro_healthcheck(self, state: ClusterState, hostname: str) -> bool:
        primary = state.desired_primary
        if primary is None:
            self._ro_healthcheck_target = None
            self._ro_unreachable_since_monotonic = None
            return True
        timeline = state.possible_write_configurations[-1].timeline
        target = (primary, timeline)
        if target != self._ro_healthcheck_target:
            self._ro_healthcheck_target = target
            self._ro_unreachable_since_monotonic = None
        unreachable = self.db.is_host_unreachable(primary, check_primary=False)
        checked_at_monotonic = time.monotonic()
        checked_at = time.time()
        if unreachable:
            if self._ro_unreachable_since_monotonic is None:
                self._ro_unreachable_since_monotonic = checked_at_monotonic
            unreachable_since = checked_at - (checked_at_monotonic - self._ro_unreachable_since_monotonic)
        else:
            self._ro_unreachable_since_monotonic = None
            unreachable_since = None
        report = PrimaryROHealthcheck(state.state_id, primary, timeline, unreachable_since, checked_at)
        return self.zk.write_host_primary_ro_healthcheck(hostname, report)

    def _maybe_start(self, state: ClusterState, hostname: str) -> None:
        primary = state.desired_primary
        if primary is None or hostname not in self.electorate(state) or time.time() < state.next_failover_after:
            return
        last_seen = self.zk.get_last_primary_availability_time()
        if last_seen is None:
            logging.debug('Cannot evaluate failover: last primary availability time is missing')
            return
        elapsed = time.time() - last_seen
        if elapsed < self.config.primary_unavailability_timeout:
            logging.debug('Waiting for primary %s unavailability timeout: %.1f of %.1f seconds elapsed', primary, elapsed, self.config.primary_unavailability_timeout)
            return
        logging.debug('Primary %s has been unavailable for %.1f seconds; checking failover conditions', primary, elapsed)
        timeline = state.possible_write_configurations[-1].timeline
        failed_checks = set()
        now = time.time()
        max_report_age = max(3 * self.config.iteration_timeout, 1.0)
        for candidate in sorted(self.electorate(state)):
            report = self.zk.get_host_primary_ro_healthcheck(candidate)
            if not report or report.state_id != state.state_id or report.primary != primary or report.timeline != timeline:
                continue
            if report.unreachable_since is not None and 0 <= now - report.checked_at <= max_report_age and report.checked_at - report.unreachable_since >= self.config.primary_unavailability_timeout:
                failed_checks.add(candidate)
        for configuration in state.possible_write_configurations:
            count = len(set(configuration.replicas) & failed_checks)
            if count < configuration.read_quorum:
                logging.debug(
                    'Waiting for primary %s RO healthcheck read quorum on timeline %s: %s of %s candidates',
                    primary, configuration.timeline, count, configuration.read_quorum,
                )
                return
        logging.debug('RO healthcheck read quorum reports primary %s unreachable for at least %.1f seconds in every write configuration', primary, self.config.primary_unavailability_timeout)
        self._start_voting(state, primary, last_seen)

    def start_from_primary(self, state: ClusterState, hostname: str) -> None:
        if hostname != state.desired_primary:
            return
        self.db.pgpooler('stop')
        if state.operation.kind == 'failover':
            self.zk.release_if_hold(self.zk.FAILOVER_MANAGER_LOCK_PATH)
            return
        if state.operation.phase == 'promoting':
            return
        now = time.time()
        if now < state.next_failover_after:
            return
        self._start_voting(state, hostname, now, release_manager_lock=True)

    def _start_voting(self, state: ClusterState, primary: str, started_at: float, *, release_manager_lock: bool = False) -> None:
        timelines = {configuration.timeline for configuration in state.possible_write_configurations}
        if len(timelines) != 1:
            logging.error('Failover v1 cannot handle multiple input timelines')
            return
        if any(configuration.primary != primary for configuration in state.possible_write_configurations):
            logging.error('Failover v1 requires one previous primary')
            return
        if any(len(config.replicas) < config.read_quorum for config in state.possible_write_configurations):
            logging.error('Failover cannot reach a read quorum in a write configuration without replicas')
            return
        logging.debug('Failover v1 input is eligible: primary %s, timeline %s', primary, next(iter(timelines)))
        if not self.zk.try_acquire_lock(self.zk.FAILOVER_MANAGER_LOCK_PATH):
            logging.debug('Failover manager lock is held by another host')
            return
        try:
            self._enter_voting(state, primary, started_at)
        finally:
            if release_manager_lock:
                # The primary starts voting, then an eligible replica takes over coordination.
                self.zk.release_if_hold(self.zk.FAILOVER_MANAGER_LOCK_PATH)

    def _enter_voting(self, state: ClusterState, primary: str, started_at: float) -> None:
        logging.debug('Acquired failover manager lock; starting voting with cluster state CAS')
        electorate = sorted(self.electorate(state))
        operation = Operation(
            'failover', 'voting', previous_primary=primary,
            electorate=tuple(electorate), deadline=time.time() + self.config.election_timeout,
            request_id=state.operation.request_id if state.operation.kind == 'switchover' else '',
        )
        cooldown = operation.deadline + self.config.min_failover_timeout
        if self.zk.cas_cluster_state(state, state.evolve(operation=operation, next_failover_after=cooldown)):
            logging.warning('Started failover voting for primary %s with electorate %s', primary, electorate)
            self.timings.start('downtime', ts=started_at)
            self.timings.start('failover', ts=started_at)
            if not self._fail_switchover_request(operation):
                logging.debug('Switchover request status was not updated; failover coordinator will retry')
            if state.operation.kind == 'switchover':
                self.timings.stop('switchover', track_as='switchover_failure')
        else:
            logging.debug('Cluster state CAS failed while starting failover voting')

    def _fail_switchover_request(self, operation: Operation) -> bool:
        request_id = operation.request_id
        if not request_id:
            return True
        request = self.zk.get_switchover_request()
        if not request or request[0].request_id != request_id:
            return True
        if request[0].status in ('failed', 'done'):
            return True
        failed = replace(request[0], status='failed', source_primary=request[0].source_primary or operation.previous_primary)
        return self.zk.set_switchover_request(failed, request[1])

    def _vote(self, state: ClusterState, db_state: DbState, hostname: str) -> None:
        if hostname not in state.operation.electorate or db_state.role != 'replica':
            return
        old_vote = self.zk.get_failover_vote(hostname)
        if old_vote and old_vote.state_id == state.state_id and old_vote.valid:
            return
        try:
            self.db.disable_archive_restore_for_vote(self.config.archive_restore_disable_timeout)
            if not self.db.disable_wal_receiver(self.config.walreceiver_disable_timeout):
                return
            timeline, lsn = self.db.lwaldump_with_timeline()
            expected_timeline = state.possible_write_configurations[0].timeline
            if timeline != expected_timeline:
                vote = FailoverVote(state.state_id, False, timeline=timeline)
            else:
                vote = FailoverVote(state.state_id, True, timeline, lsn, self.db.get_next_local_timeline(timeline))
            self.zk.write_failover_vote(vote)
        except Exception:
            logging.exception('Could not measure durable WAL for failover vote')
            self.zk.write_failover_vote(FailoverVote(state.state_id, False))

    def _valid_votes(self, state: ClusterState) -> dict[str, FailoverVote]:
        result: dict[str, FailoverVote] = {}
        timeline = state.possible_write_configurations[0].timeline
        for host in state.operation.electorate:
            vote = self.zk.get_failover_vote(host)
            if vote and vote.state_id == state.state_id and vote.valid and vote.timeline == timeline:
                result[host] = vote
        return result

    def _coordinate_voting(self, state: ClusterState) -> None:
        if not self.zk.try_acquire_lock(self.zk.FAILOVER_MANAGER_LOCK_PATH):
            return
        fresh = self.zk.get_cluster_state()
        if fresh is None or fresh.state_id != state.state_id:
            return
        if not self._fail_switchover_request(fresh.operation):
            return
        votes = self._valid_votes(fresh)
        all_read_quorums_reached = True
        for configuration in fresh.possible_write_configurations:
            voted_replicas = [replica for replica in configuration.replicas if replica in votes]
            if len(voted_replicas) < configuration.read_quorum:
                all_read_quorums_reached = False
                break
        if all_read_quorums_reached:
            winner = max(votes, key=lambda host: (votes[host].lsn, host))
            source = fresh.possible_write_configurations[-1]
            target = WriteConfiguration(votes[winner].next_timeline, winner, tuple(sorted(votes)))
            operation = replace(fresh.operation, phase='promoting')
            self.zk.cas_cluster_state(fresh, fresh.evolve(
                desired_primary=winner, operation=operation,
                possible_write_configurations=(*fresh.possible_write_configurations, target),
            ))
            logging.warning('Selected failover winner %s from timeline %s at LSN %s', winner, source.timeline, votes[winner].lsn)
            return
        if time.time() >= fresh.operation.deadline:
            fallback = Operation('idle') if len(fresh.possible_write_configurations) == 1 else Operation('durability_transition', 'in_progress')
            if self.zk.cas_cluster_state(fresh, fresh.evolve(operation=fallback)):
                logging.warning('Failover voting timed out; returned to %s', fallback.kind)
                self.timings.stop('failover', track_as='failover_failure')
                self.zk.release_if_hold(self.zk.FAILOVER_MANAGER_LOCK_PATH)

    def _promote(self, state: ClusterState, db_state: DbState, hostname: str) -> None:
        if hostname != state.desired_primary:
            return
        target = state.possible_write_configurations[-1]
        expected_ssn = ssn_for(target)
        if db_state.role == 'replica':
            if self.db.get_fresh_ssn() != expected_ssn:
                self.db.change_replication_type(expected_ssn)
                return
            # TODO: Verify that all WAL senders have applied the target SSN before promotion.
            self.db.promote()
            return
        if db_state.role != 'primary':
            return
        actual_timeline = self.db.get_primary_timeline()
        if actual_timeline <= max(config.timeline for config in state.possible_write_configurations[:-1]):
            logging.error('Promoted primary did not advance the timeline; manual recovery required')
            self.db.pgpooler('stop')
            return
        self.db.ensure_pooler_started()
        self.timings.stop('downtime')
        if actual_timeline != target.timeline:
            self.zk.write_failover_participant(FailoverParticipant(state.state_id, actual_timeline))
            return
        if self.db.write_durability_barrier(state.state_id):
            self.zk.write_failover_participant(FailoverParticipant(state.state_id, actual_timeline, barrier=True))

    def _coordinate_promotion(self, state: ClusterState) -> None:
        if not self.zk.try_acquire_lock(self.zk.FAILOVER_MANAGER_LOCK_PATH):
            return
        fresh = self.zk.get_cluster_state()
        if fresh is None or fresh.state_id != state.state_id:
            return
        if not self._fail_switchover_request(fresh.operation):
            return
        target = fresh.possible_write_configurations[-1]
        result = self.zk.get_failover_participant(target.primary)
        if not result or result.state_id != fresh.state_id:
            return
        if result.timeline != target.timeline:
            actual = WriteConfiguration(result.timeline, target.primary, target.members)
            self.zk.cas_cluster_state(fresh, fresh.evolve(possible_write_configurations=(*fresh.possible_write_configurations[:-1], actual)))
            return
        if result.barrier:
            if self.zk.cas_cluster_state(fresh, fresh.evolve(
                operation=Operation('idle'), possible_write_configurations=(target,), next_failover_after=0.0,
            )):
                self.zk.write_last_failover_time()
                self.timings.stop('failover')
                self.zk.release_if_hold(self.zk.FAILOVER_MANAGER_LOCK_PATH)
