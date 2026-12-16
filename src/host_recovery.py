"""Rejoin a host to the cluster by switching its WAL source or rewinding it."""

import logging
import os
import time
from dataclasses import dataclass
from typing import TYPE_CHECKING

from . import helpers
from .log_formatters import log_event
from .pg import Postgres
from .types import DbState, WalReceiverInfo, ZkState
from .zk import Zookeeper

if TYPE_CHECKING:
    from .main import PgconsulConfig


FAILOVER_IN_PROGRESS = ('creating_slots', 'promoting', 'checkpointing')
SWITCHOVER_IN_PROGRESS = ('initiated', 'candidate_found')


def rewind_flag_path(working_dir: str) -> str:
    return os.path.join(working_dir, '.pgconsul_rewind_fail.flag')


def rewind_flag_is_set(working_dir: str) -> bool:
    return os.path.exists(rewind_flag_path(working_dir))


def receiver_streams_from(receiver: WalReceiverInfo | None, source: str | None) -> bool:
    return bool(receiver and source and receiver.status == 'streaming' and receiver.sender_host == source)


@dataclass
class RecoveryState:
    """Progress of the local host's attempt to follow a WAL source."""

    # Hostname of the selected WAL source. Empty until a source is selected.
    source: str = ''
    # Hostname holding the ZooKeeper leader lock for this attempt.
    cluster_leader: str | None = None
    # ZooKeeper cluster timeline for this attempt.
    cluster_timeline: int | None = None
    # Monotonic time of the last WAL progress or the start of waiting for progress.
    last_progress_at: float | None = None
    # Latest WAL segment filename reported in the PostgreSQL startup process title.
    startup_segment: str = ''
    # Highest local pg_last_wal_replay_lsn() observed, stored as a byte offset.
    replay_lsn: int | None = None
    # Whether the next recovery step should prepare or run pg_rewind.
    rewind_required: bool = False
    # Number of failed pg_rewind attempts for which the source remained reachable.
    rewind_attempts: int = 0
    # Whether pg_rewind succeeded or reported that no rewind was needed.
    rewind_finished: bool = False


class HostRecovery:
    def __init__(self, db: Postgres, zk: Zookeeper, config: 'PgconsulConfig') -> None:
        self.db = db
        self.zk = zk
        self.config = config
        self.recovery_state = RecoveryState()
        self._stream_from_unreachable_since: float | None = None

    def reset(self) -> None:
        self.recovery_state = RecoveryState()

    def rewind_after_handoff(self, leader: str, timeline: int | None) -> None:
        self.recovery_state = RecoveryState(source=leader, cluster_leader=leader, cluster_timeline=timeline, rewind_required=True)

    def return_to_cluster(self, zk_state: ZkState, db_state: DbState, hostname: str) -> bool:
        is_switchover = zk_state.switchover_state in SWITCHOVER_IN_PROGRESS
        now = time.monotonic()
        self._update_source_availability(now)
        source = zk_state.switchover_candidate if is_switchover else self._select_target(zk_state, hostname, now)
        if not source or source == hostname:
            return False

        self._set_target(source, zk_state)
        self.acquire_replication_source_slot_lock(source)
        if db_state.role is not None:
            self.db.postgresql_start_pending()

        if db_state.connection_timed_out and db_state.running:
            # A SQL timeout leaves the running server's role unknown. Defer startup recovery and rewind.
            return False

        recovery_state = self.recovery_state
        if not recovery_state.rewind_finished and helpers.is_op_destructive(self.zk.get_host_op(hostname)):
            recovery_state.rewind_required = True
        if recovery_state.rewind_required:
            self._rewind_step(zk_state, db_state, hostname)
        elif db_state.role == 'replica':
            return self._live_replica_step(zk_state, db_state, now, is_switchover)
        else:
            self._stopped_replica_step(zk_state, db_state, now)
        return False

    def _update_source_availability(self, now: float) -> None:
        source = self.config.stream_from
        if not source:
            return
        if self.db.is_host_unreachable(source, check_primary=False):
            if self._stream_from_unreachable_since is None:
                self._stream_from_unreachable_since = now
        else:
            self._stream_from_unreachable_since = None

    def _select_target(self, zk_state: ZkState, hostname: str, now: float) -> str | None:
        leader = zk_state.lock_holder
        if leader == hostname:
            return None
        stream_from = self.config.stream_from
        since = self._stream_from_unreachable_since
        source_available = since is None or now - since < self.config.primary_unavailability_timeout
        if stream_from and stream_from not in (hostname, leader) and source_available:
            receiver = self.zk.get_host_wal_receiver(stream_from)
            if receiver is not None and receiver.status == 'streaming':
                return stream_from
        return leader

    def _set_target(self, source: str, zk_state: ZkState) -> None:
        if self.recovery_state.source != source:
            self.recovery_state = RecoveryState(source=source)
        recovery_state = self.recovery_state
        # A promotion of the same source preserves WAL progress but invalidates prior rewind results.
        if recovery_state.cluster_leader != zk_state.lock_holder or recovery_state.cluster_timeline != zk_state.timeline:
            recovery_state.rewind_finished = False
            recovery_state.rewind_attempts = 0
        recovery_state.cluster_leader = zk_state.lock_holder
        recovery_state.cluster_timeline = zk_state.timeline

    def _leader_is_current(self, zk_state: ZkState) -> bool:
        return (zk_state.lock_holder is not None
                and self.zk.get_current_lock_holder() == zk_state.lock_holder
                and self.zk.get_timeline() == zk_state.timeline
                and self.zk.get_switchover_state() not in SWITCHOVER_IN_PROGRESS
                and self.zk.get_failover_state() not in FAILOVER_IN_PROGRESS)

    def _recovery_timed_out(self, now: float) -> bool:
        recovery_state = self.recovery_state
        if recovery_state.last_progress_at is not None and now - recovery_state.last_progress_at < self.config.recovery_timeout:
            return False
        source = recovery_state.source
        if self.db.is_host_unreachable(source, check_primary=source == recovery_state.cluster_leader):
            # Give the replica time to catch up once its source returns.
            recovery_state.last_progress_at = None
            return False
        if recovery_state.last_progress_at is None:
            recovery_state.last_progress_at = now
            return False
        return True

    def _live_replica_step(self, zk_state: ZkState, db_state: DbState, now: float, is_switchover: bool) -> bool:
        recovery_state = self.recovery_state
        source = recovery_state.source
        streaming = self.streams_from(db_state, source)
        if streaming or not is_switchover:
            self.db.ensure_replaying_wal()
            if zk_state.switchover_state is None:
                self.db.ensure_restoring_wal()

        if streaming:
            self.reset()
            return True

        if self.db.get_configured_primary_fqdn() != source:
            if is_switchover and self.db.is_host_unreachable(source, check_primary=False):
                return False
            if is_switchover and self.config.primary_switch_disable_archive_restore:
                self.db.stop_restoring_wal()
            if self.db.repoint_replica_to(source):
                recovery_state.last_progress_at = time.monotonic()
            return False
        if is_switchover:
            return False

        replay_lsn = self.db.replay_lsn()
        if replay_lsn is not None and (recovery_state.replay_lsn is None or replay_lsn > recovery_state.replay_lsn):
            recovery_state.replay_lsn = replay_lsn
            recovery_state.last_progress_at = now

        timed_out = self._recovery_timed_out(now)
        if not recovery_state.rewind_finished and self.db.replayed_past_fork(source):
            recovery_state.rewind_required = True
        elif timed_out and replay_lsn is not None:
            _, source_lsn = self.db.get_source_wal_position(source)
            if source_lsn > replay_lsn:
                self._request_resetup(zk_state, 'WAL replay stalled behind the replication source')
        return False

    def _stopped_replica_step(self, zk_state: ZkState, db_state: DbState, now: float) -> None:
        recovery_state = self.recovery_state
        start_pending = self.db.postgresql_start_pending()
        if db_state.running or self.db.is_postgresql_running():
            segment = self.db.startup_wal_segment()
            if segment is not None and segment > recovery_state.startup_segment:
                recovery_state.startup_segment = segment
                recovery_state.last_progress_at = now
            if not self._recovery_timed_out(now):
                return
            if recovery_state.rewind_finished:
                self._request_resetup(zk_state, 'PostgreSQL startup stalled after pg_rewind')
            else:
                recovery_state.rewind_required = True
            return

        if start_pending:
            return
        if recovery_state.last_progress_at is not None and not recovery_state.rewind_finished:
            recovery_state.rewind_required = True
            return

        if not self.db.reset_wal_sources_stopped() or self.db.recovery_conf('create', recovery_state.source) != 0:
            return
        if self.db.request_postgresql_start(self.config.recovery_timeout):
            recovery_state.last_progress_at = time.monotonic()

    def _rewind_step(self, zk_state: ZkState, db_state: DbState, hostname: str) -> None:
        if not zk_state.lock_holder:
            logging.info('Waiting for a leader before pg_rewind')
            return
        recovery_state = self.recovery_state
        origin = recovery_state.source
        if db_state.running or self.db.is_postgresql_running():
            logging.info('Requesting PostgreSQL shutdown before pg_rewind')
            self.db.stop_postgresql(timeout=self.config.recovery_timeout, wait=False)
            return
        if self.db.postgresql_start_pending():
            logging.info('Waiting for the PostgreSQL start command to finish before pg_rewind')
            return
        if self.db.is_host_unreachable(origin, check_primary=origin == zk_state.lock_holder):
            logging.info('Waiting for rewind source %s to become reachable', origin)
            return
        if recovery_state.rewind_attempts >= max(1, self.config.max_rewind_retries):
            logging.warning('pg_rewind failed %s times. Requesting resetup', recovery_state.rewind_attempts)
            self._request_resetup(zk_state, f'pg_rewind failed {recovery_state.rewind_attempts} times')
            return
        if not self.db.prepare_rewind_source(origin, self.config.recovery_timeout):
            logging.info('Waiting for a checkpoint on the current timeline of rewind source %s', origin)
            return
        if not self._leader_is_current(zk_state):
            logging.info('Waiting for stable leadership before pg_rewind. Observed leader %s on timeline %s', zk_state.lock_holder, zk_state.timeline)
            return
        # A crash during pg_rewind can leave local files partially rewritten.
        if not self.zk.write_host_op('rewind', hostname):
            logging.warning('Could not write the rewind marker for %s to ZooKeeper. Will retry', hostname)
            return
        self.db.pgpooler('stop')
        log_event('REWIND', detail=f'Starting pg_rewind from {origin}', level='warning')
        self.db.request_rewind(origin)

    def poll_rewind(self, zk_state: ZkState) -> bool:
        """Return whether this iteration polled or finished a rewind."""
        result = self.db.poll_rewind()
        if result is None:
            return False
        if result == 'running':
            logging.info('Waiting for pg_rewind from %s to finish', self.recovery_state.source)
            return True

        recovery_state = self.recovery_state
        if (
            recovery_state.cluster_leader != zk_state.lock_holder
            or recovery_state.cluster_timeline != zk_state.timeline
            or not self._leader_is_current(zk_state)
        ):
            # Keep the operation marker so recovery checks the data against the new source.
            self.reset()
            return True

        origin = recovery_state.source
        if result == 'failed':
            if not self.db.is_host_unreachable(origin, check_primary=origin == zk_state.lock_holder):
                recovery_state.rewind_attempts += 1
            return True

        self.recovery_state = RecoveryState(
            source=origin, cluster_leader=zk_state.lock_holder, cluster_timeline=zk_state.timeline, rewind_finished=True,
        )
        self.zk.delete_host_op()
        return True

    def _request_resetup(self, zk_state: ZkState, reason: str) -> None:
        if not self._leader_is_current(zk_state):
            return
        self.db.pgpooler('stop')
        if self.db.is_postgresql_running() and self.db.stop_postgresql(timeout=self.config.recovery_timeout) != 0:
            return
        if not self._leader_is_current(zk_state):
            return
        with open(rewind_flag_path(self.config.working_dir), 'w') as fobj:
            fobj.write(str(time.time()))
        log_event('RESETUP', detail=reason, level='error')

    def streams_from(self, db_state: DbState, source: str | None) -> bool:
        if source is None or not receiver_streams_from(db_state.wal_receiver, source):
            return False
        # The receiver can say streaming before START_REPLICATION succeeds.
        # The sender confirms that it has accepted the request and caught up.
        application_name = helpers.app_name_from_fqdn(helpers.get_hostname())
        replicas = self.zk.get_host_replics_info(source) or []
        return any(replica.application_name == application_name and replica.state == 'streaming' for replica in replicas)

    def acquire_replication_source_slot_lock(self, source):
        if not self.config.replication_slots_polling:
            return
        # We need to drop the slot in the old primary.
        # But we don't know who the primary was (probably there are many of them).
        # So, we need to release the lock on all hosts.
        replication_sources = self.zk.get_children(self.zk.HOST_REPLICATION_SOURCES)
        if replication_sources:
            for host in replication_sources:
                if source != host:
                    self.zk.release_if_hold(os.path.join(self.zk.HOST_REPLICATION_SOURCES, host), read_lock=True)
        else:
            logging.warning(
                'Could not get all hosts list from ZK.'
                'Can not release old replication slot locks. We will skip it this time'
            )
        if source:
            # And acquire lock (then new_primary will create replication slot)
            self.zk.acquire_lock(os.path.join(self.zk.HOST_REPLICATION_SOURCES, source), read_lock=True)
