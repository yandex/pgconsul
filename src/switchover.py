"""Persistent switchover protocol without PostgreSQL synchronous-quorum patches."""

import logging
import time
from dataclasses import replace
from typing import Any
from uuid import uuid4

from . import helpers
from .cluster_state import ClusterState, Operation, WriteConfiguration
from .durability import ssn_for
from .pg import Postgres
from .timings import TimingTracker
from .types import DbState, SwitchoverRequest
from .zk import Zookeeper


class Switchover:
    def __init__(self, db: Postgres, zk: Zookeeper, config: Any, timings: TimingTracker):
        self.db = db
        self.zk = zk
        self.config = config
        self.timings = timings

    def advance(self, state: ClusterState, db_state: DbState, hostname: str) -> bool:
        """Return whether this host is handling an active switchover."""
        operation = state.operation
        if operation.kind != 'switchover':
            return False
        if operation.phase == 'tuning_ssn' and hostname == operation.source and db_state.role == 'primary':
            self.db.ensure_pooler_started()
            self._tune(state)
            return True
        if operation.phase == 'promoting':
            if hostname == operation.source and db_state.role == 'primary':
                self._retire_source(state, db_state)
                return True
            if hostname == state.desired_primary:
                self._promote_target(state, db_state)
                return True
        return False

    def _set_request_status(self, operation: Operation, status: str) -> bool:
        request = self.zk.get_switchover_request()
        if request is None or request[0].request_id != operation.request_id:
            # A new request may replace the completed one before the final cluster state CAS.
            return status == 'done'
        value, version = request
        if value.status == status:
            return True
        if value.status in ('done', 'failed'):
            return False
        updated = replace(value, status=status, source_primary=operation.source)
        return self.zk.set_switchover_request(updated, version)

    def try_start(self, state: ClusterState, db_state: DbState, hostname: str) -> bool:
        if state.operation.kind != 'idle' or hostname != state.desired_primary or db_state.role != 'primary':
            return False
        request = self.zk.get_switchover_request()
        if request is None:
            return False
        value, _ = request
        if value.status != 'requested' or value.source_primary not in (None, state.desired_primary):
            return False
        source = state.possible_write_configurations[0]
        streaming = {row.application_name: row for row in db_state.replics_info or [] if row.state == 'streaming'}
        connected: set[str] = set()
        for host in source.replicas:
            if not self.zk.is_host_alive(host):
                continue
            replica = streaming.get(helpers.app_name_from_fqdn(host))
            if replica is None or replica.replay_lag_msec is None:
                continue
            if replica.replay_lag_msec > self.config.max_allowed_switchover_lag_ms and not self.config.allow_potential_data_loss:
                logging.info('Switchover candidate %s replay lag %s ms exceeds the limit of %s ms',
                             host, replica.replay_lag_msec, self.config.max_allowed_switchover_lag_ms)
                continue
            connected.add(host)
        requested = value.target_primary
        if requested is not None:
            if requested not in connected:
                return False
            target = requested
        elif connected:
            target = max(connected, key=lambda host: (int(self.zk.get_host_prio(host) or 0), host))
        else:
            return False
        operation = Operation(
            'switchover', 'tuning_ssn', request_id=value.request_id, source=source.primary,
            target=target, original_members=source.members,
            deadline=time.time() + (value.timeout or self.config.switchover_rollback_timeout),
        )
        if self.zk.cas_cluster_state(state, state.evolve(operation=operation)):
            self.timings.start('switchover')
            self._set_request_status(operation, 'in_progress')
        return True

    def _tune(self, state: ClusterState) -> None:
        operation = state.operation
        self._set_request_status(operation, 'in_progress')
        request = self.zk.get_switchover_request()
        request_failed = bool(request and request[0].request_id == operation.request_id and request[0].status == 'failed')
        if request_failed or time.time() >= operation.deadline:
            self._set_request_status(operation, 'failed')
            if len(state.possible_write_configurations) == 1:
                updated = self.zk.cas_cluster_state(state, state.evolve(operation=Operation('idle')))
            else:
                updated = self.zk.cas_cluster_state(state, state.evolve(operation=Operation('durability_transition', 'in_progress')))
            if updated:
                self.timings.stop('switchover', track_as='switchover_failure')
            return
        source = state.possible_write_configurations[-1]
        handoff_members = tuple(sorted((operation.source, operation.target)))
        if source.members != handoff_members:
            if len(state.possible_write_configurations) != 1:
                self._finish_tuning_transition(state)
            else:
                handoff = WriteConfiguration(source.timeline, source.primary, handoff_members)
                self.zk.cas_cluster_state(state, state.evolve(possible_write_configurations=(source, handoff)))
            return
        if len(state.possible_write_configurations) != 1:
            self._finish_tuning_transition(state)
            return
        if self.db.get_fresh_ssn() != ssn_for(source):
            self.db.change_replication_type(ssn_for(source))
            return
        if not self.db.write_wal_barrier(state.state_id):
            return
        target_members = tuple(sorted(set(operation.original_members) - {operation.source}))
        target = WriteConfiguration(self.db.get_next_local_timeline(source.timeline), operation.target, target_members)
        self.zk.cas_cluster_state(state, state.evolve(
            desired_primary=operation.target, operation=replace(operation, phase='promoting'),
            possible_write_configurations=(source, target),
        ))

    def _finish_tuning_transition(self, state: ClusterState) -> None:
        target = state.possible_write_configurations[-1]
        expected = ssn_for(target)
        if self.db.get_fresh_ssn() != expected:
            self.db.change_replication_type(expected)
            return
        if not self.db.write_wal_barrier(state.state_id):
            return
        self.zk.cas_cluster_state(state, state.evolve(possible_write_configurations=(target,)))

    def _retire_source(self, state: ClusterState, db_state: DbState) -> None:
        target = state.operation.target
        relevant = {
            helpers.app_name_from_fqdn(host) for host in state.operation.original_members
            if host != state.operation.source
        }
        connected = {
            row.application_name for row in db_state.replics_info or [] if row.state == 'streaming' and row.application_name in relevant
        }
        target_name = helpers.app_name_from_fqdn(target)
        if target_name in connected and connected - {target_name}:
            return
        logging.warning('Switchover handoff is irreversible; retiring source primary')
        if self.timings.get_start('downtime') is None:
            self.timings.start('downtime')
        self.db.pgpooler('stop')
        self.db.stop_postgresql(timeout=self.config.recovery_timeout)

    def _promote_target(self, state: ClusterState, db_state: DbState) -> None:
        target = state.possible_write_configurations[-1]
        expected_ssn = ssn_for(target)
        if db_state.role == 'replica':
            if self.db.restore_command_is_vote_marker():
                self.db.resume_restoring_wal()
                return
            if self.db.get_fresh_ssn() != expected_ssn:
                self.db.change_replication_type(expected_ssn)
                return
            connected = {
                row.application_name for row in db_state.replics_info or [] if row.state == 'streaming'
            }
            ready = sum(helpers.app_name_from_fqdn(host) in connected for host in target.replicas)
            if ready < target.write_quorum:
                return
            fresh = self.zk.get_cluster_state()
            if fresh is None or fresh.state_id != state.state_id:
                return
            self.db.promote()
            return
        if db_state.role != 'primary':
            if time.time() >= state.operation.deadline:
                logging.error('Switchover target unavailable after handoff; manual recovery required')
            return
        actual_timeline = self.db.get_primary_timeline()
        if actual_timeline <= state.possible_write_configurations[0].timeline:
            logging.error('Switchover target did not advance the timeline; manual recovery required')
            self.db.pgpooler('stop')
            return
        if self.db.get_fresh_ssn() != expected_ssn:
            self.db.change_replication_type(expected_ssn)
            return
        self.db.ensure_pooler_started()
        self.timings.stop('downtime')
        if actual_timeline != target.timeline:
            actual = WriteConfiguration(actual_timeline, target.primary, target.members)
            self.zk.cas_cluster_state(state, state.evolve(possible_write_configurations=(state.possible_write_configurations[0], actual)))
            return
        if not self.db.write_wal_barrier(state.state_id):
            return
        if not self._set_request_status(state.operation, 'done'):
            return
        if self.zk.cas_cluster_state(state, state.evolve(
            operation=Operation('idle'), possible_write_configurations=(target,),
        )):
            self.zk.write_last_switchover_time()
            self.timings.stop('switchover')


def create_switchover_request(
    zk: Zookeeper, state: ClusterState, source: str | None, target: str | None, timeout: float,
) -> str | None:
    if state.version is None or not state.initialized:
        return None
    request_id = str(uuid4())
    request = SwitchoverRequest(request_id, 'requested', timeout, source, target)
    current = zk.get_switchover_request()
    if current and current[0].status not in ('done', 'failed'):
        return None
    version = current[1] if current else None
    return request_id if zk.set_switchover_request(request, version, cluster_version=state.version) else None
