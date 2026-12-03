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
from .types import DbState
from .zk import Zookeeper


class Failover:
    def __init__(self, db: Postgres, zk: Zookeeper, config: Any, timings: TimingTracker):
        self.db = db
        self.zk = zk
        self.config = config
        self.timings = timings
        self._logged_start_block: tuple[str, str] | None = None

    @staticmethod
    def electorate(state: ClusterState) -> set[str]:
        return {host for configuration in state.possible_write_configurations for host in configuration.replicas}

    def tick(self, state: ClusterState, db_state: DbState, hostname: str) -> None:
        operation = state.operation
        if operation.kind == 'failover':
            if operation.phase == 'voting':
                self._vote(state, db_state, hostname)
                if hostname in operation.electorate and db_state.role == 'replica':
                    self._coordinate_voting(state)
            elif operation.phase == 'promoting':
                self._promote(state, db_state, hostname)
                if hostname in operation.electorate and db_state.role in ('replica', 'primary'):
                    self._coordinate_promotion(state)
            return
        self.zk.release_if_hold(self.zk.FAILOVER_MANAGER_LOCK_PATH)
        if self.config.autofailover and db_state.role == 'replica':
            self._maybe_start(state, hostname)

    def _maybe_start(self, state: ClusterState, hostname: str) -> None:
        primary = state.desired_primary
        if primary is None or hostname not in self.electorate(state) or time.time() < state.next_failover_after:
            self._logged_start_block = None
            return
        last_seen = self.zk.get_last_primary_availability_time()
        if last_seen is None:
            logging.debug('Cannot evaluate failover: last primary availability time is missing')
            self._logged_start_block = None
            return
        elapsed = time.time() - last_seen
        if elapsed < self.config.primary_unavailability_timeout:
            logging.debug('Waiting for primary %s unavailability timeout: %.1f of %.1f seconds elapsed', primary, elapsed, self.config.primary_unavailability_timeout)
            self._logged_start_block = None
            return
        logging.debug('Primary %s has been unavailable for %.1f seconds; checking failover conditions', primary, elapsed)
        if self.zk.is_host_alive(primary):
            logging.debug('Skipping failover: primary %s still holds its alive lock', primary)
            self._logged_start_block = None
            return
        if not self.db.is_host_unreachable(primary, check_primary=False):
            logging.debug('Skipping failover: primary %s is reachable over PostgreSQL', primary)
            self._logged_start_block = None
            return
        logging.debug('Primary %s has no alive lock and is unreachable over PostgreSQL', primary)
        timelines = {configuration.timeline for configuration in state.possible_write_configurations}
        if len(timelines) != 1:
            self._log_start_block(state, 'Automatic failover v1 cannot handle multiple input timelines')
            return
        if any(configuration.primary != primary for configuration in state.possible_write_configurations):
            self._log_start_block(state, 'Automatic failover v1 requires one previous primary')
            return
        logging.debug('Failover v1 input is eligible: primary %s, timeline %s', primary, next(iter(timelines)))
        self._logged_start_block = None
        if not self.zk.try_acquire_lock(self.zk.FAILOVER_MANAGER_LOCK_PATH):
            logging.debug('Failover manager lock is held by another host')
            return
        logging.debug('Acquired failover manager lock; checking cluster state revision')
        fresh = self.zk.get_cluster_state()
        if fresh is None or fresh.state_id != state.state_id:
            logging.debug('Cluster state changed before failover voting: expected %s, got %s', state.state_id, fresh.state_id if fresh else None)
            return
        electorate = sorted(self.electorate(state))
        operation = Operation(
            'failover', 'voting', previous_primary=primary,
            electorate=tuple(electorate), deadline=time.time() + self.config.election_timeout,
            request_id=state.operation.request_id if state.operation.kind == 'switchover' else '',
        )
        cooldown = operation.deadline + self.config.min_failover_timeout
        if self.zk.cas_cluster_state(fresh, fresh.evolve(operation=operation, next_failover_after=cooldown)):
            logging.warning('Started failover voting for primary %s with electorate %s', primary, electorate)
            self.timings.start('downtime', ts=last_seen)
            self.timings.start('failover', ts=last_seen)
            if not self._fail_switchover_request(operation):
                logging.debug('Switchover request status was not updated; failover coordinator will retry')
            if state.operation.kind == 'switchover':
                self.timings.stop('switchover', track_as='switchover_failure')
        else:
            logging.debug('Cluster state CAS failed while starting failover voting')

    def _log_start_block(self, state: ClusterState, reason: str) -> None:
        marker = (state.state_id, reason)
        if marker != self._logged_start_block:
            logging.error('%s', reason)
            self._logged_start_block = marker

    def _fail_switchover_request(self, operation: Operation) -> bool:
        request_id = operation.request_id
        if not request_id:
            return True
        request = self.zk.get_switchover_request()
        if not request or request[0].get('request_id') != request_id:
            return False
        if request[0].get('status') == 'failed':
            return True
        if request[0].get('status') == 'done':
            return False
        return self.zk.set_switchover_request(dict(request[0], status='failed'), request[1])

    def _vote(self, state: ClusterState, db_state: DbState, hostname: str) -> None:
        if hostname not in state.operation.electorate or db_state.role != 'replica':
            return
        old_vote = self.zk.get_failover_vote(hostname)
        if old_vote and old_vote.get('state_id') == state.state_id and old_vote.get('valid') is True:
            return
        previous_primary = state.operation.previous_primary
        if not self.db.is_host_unreachable(previous_primary, check_primary=False):
            return
        try:
            self.db.disable_archive_restore_for_vote(self.config.archive_restore_disable_timeout)
            if not self.db.disable_wal_receiver(self.config.walreceiver_disable_timeout):
                return
            timeline, lsn = self.db.lwaldump_with_timeline()
            expected_timeline = state.possible_write_configurations[0].timeline
            if timeline != expected_timeline:
                vote = {'state_id': state.state_id, 'valid': False, 'timeline': timeline}
            else:
                vote = {
                    'state_id': state.state_id, 'valid': True, 'timeline': timeline, 'lsn': lsn,
                    'next_timeline': self.db.get_next_local_timeline(timeline),
                }
            self.zk.write_failover_vote(vote)
        except Exception:
            logging.exception('Could not measure durable WAL for failover vote')
            self.zk.write_failover_vote({'state_id': state.state_id, 'valid': False})

    def _valid_votes(self, state: ClusterState) -> dict[str, dict]:
        result = {}
        timeline = state.possible_write_configurations[0].timeline
        for host in state.operation.electorate:
            vote = self.zk.get_failover_vote(host)
            if vote and vote.get('state_id') == state.state_id and vote.get('valid') is True and vote.get('timeline') == timeline:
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
        if all(len(set(configuration.replicas) & votes.keys()) >= configuration.read_quorum for configuration in fresh.possible_write_configurations):
            winner = max(votes, key=lambda host: (votes[host]['lsn'], host))
            source = fresh.possible_write_configurations[-1]
            target = WriteConfiguration(votes[winner]['next_timeline'], winner, tuple(sorted(votes)))
            operation = replace(fresh.operation, phase='promoting')
            self.zk.cas_cluster_state(fresh, fresh.evolve(
                desired_primary=winner, operation=operation,
                possible_write_configurations=(*fresh.possible_write_configurations, target),
            ))
            logging.warning('Selected failover winner %s from timeline %s at LSN %s', winner, source.timeline, votes[winner]['lsn'])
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
            fresh = self.zk.get_cluster_state()
            if fresh is None or fresh.state_id != state.state_id:
                return
            self.db.promote()
            return
        if db_state.role != 'primary':
            return
        actual_timeline = self.db.get_primary_timeline()
        if actual_timeline <= max(config.timeline for config in state.possible_write_configurations[:-1]):
            logging.error('Promoted primary did not advance the timeline; manual recovery required')
            self.db.pgpooler('stop')
            return
        if actual_timeline != target.timeline:
            self.zk.write_failover_participant({'state_id': state.state_id, 'promoted': True, 'timeline': actual_timeline})
            return
        if self.db.get_fresh_ssn() != expected_ssn:
            self.db.change_replication_type(expected_ssn)
            return
        if self.db.write_durability_barrier(state.state_id):
            self.zk.write_failover_participant({'state_id': state.state_id, 'promoted': True, 'timeline': actual_timeline, 'barrier': True})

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
        if not result or result.get('state_id') != fresh.state_id or not result.get('promoted'):
            return
        if result['timeline'] != target.timeline:
            actual = WriteConfiguration(result['timeline'], target.primary, target.members)
            self.zk.cas_cluster_state(fresh, fresh.evolve(possible_write_configurations=(*fresh.possible_write_configurations[:-1], actual)))
            return
        if result.get('barrier'):
            if self.zk.cas_cluster_state(fresh, fresh.evolve(
                operation=Operation('idle'), possible_write_configurations=(target,), next_failover_after=0.0,
            )):
                self.zk.write_last_failover_time()
                self.timings.stop('failover')
                self.zk.release_if_hold(self.zk.FAILOVER_MANAGER_LOCK_PATH)
