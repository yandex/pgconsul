"""Rejoin a host to the cluster one iteration at a time."""

import logging
import os
import re
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Literal

from . import helpers
from .log_formatters import log_event
from .pg import Postgres
from .replication_manager import ReplicationManager
from .slot_manager import ReplicationSlotManager
from .types import DbState, ZkState
from .zk import Zookeeper

if TYPE_CHECKING:
    from .main import PgconsulConfig


def rewind_flag_path(working_dir: str) -> str:
    # External rebuild scripts watch this filename even when no rewind was attempted.
    return os.path.join(working_dir, '.pgconsul_rewind_fail.flag')


def rewind_flag_is_set(working_dir: str) -> bool:
    return os.path.exists(rewind_flag_path(working_dir))


def read_restore_segment(status_file: str) -> str | None:
    if not status_file:
        return None
    try:
        with open(status_file, 'rb') as status:
            line = status.read()
    except FileNotFoundError:
        return None
    except OSError:
        logging.warning('Could not read WAL restore status from %s', status_file, exc_info=True)
        return None
    # Retries of the same segment do not advance recovery.
    match = re.fullmatch(rb'([0-9A-F]{24})(?: [1-9][0-9]*)?\n', line)
    return match[1].decode('ascii') if match else None


@dataclass
class WalProgress:
    # Monotonic time when we started waiting or last saw WAL advance. None until monitoring starts.
    last_progress_at: float | None = None
    # Highest pg_last_wal_replay_lsn(), in bytes.
    replay_lsn: int | None = None
    # Furthest segment reported by the startup process while SQL is unavailable.
    startup_segment: str = ''
    # Last segment requested from the archive, including unsuccessful fetches.
    restore_segment: str | None = None

    def start(self, now: float) -> None:
        if self.last_progress_at is None:
            self.last_progress_at = now

    def timed_out(self, now: float, timeout: float) -> bool:
        return self.last_progress_at is not None and now - self.last_progress_at >= timeout

    def observe(
        self, now: float, current_replay_lsn: int | None,
        current_startup_segment: str | None, current_restore_segment: str | None,
    ) -> None:
        self.start(now)
        if current_replay_lsn is not None and (self.replay_lsn is None or current_replay_lsn > self.replay_lsn):
            self.replay_lsn = current_replay_lsn
            self.last_progress_at = now
        if current_startup_segment and current_startup_segment > self.startup_segment:
            self.startup_segment = current_startup_segment
            self.last_progress_at = now

        # WAL-G keeps the last request across restarts. The first read is only a baseline.
        if current_restore_segment:
            if self.restore_segment is not None and current_restore_segment != self.restore_segment:
                self.last_progress_at = now
            self.restore_segment = current_restore_segment


RecoveryAction = Literal['rewind', 'resetup']


@dataclass
class RecoveryState:
    # Selected upstream and the leadership under which we checked it.
    source: str = ''
    cluster_leader: str | None = None
    cluster_timeline: int | None = None
    # Start of the current run of failed SQL probes to the configured cascading source.
    stream_from_unreachable_since: float | None = None
    # WAL observations since the last start, repoint or loss of streaming.
    progress: WalProgress = field(default_factory=WalProgress)
    # Earliest retry of pg_start after repeated exits without a postmaster.
    next_start_at: float | None = None
    # Keep retrying this action until it succeeds or the source, leader or timeline changes.
    pending_action: RecoveryAction | None = None
    # Failed rewinds against a reachable source during this recovery.
    rewind_attempts: int = 0
    # A successful rewind gives PostgreSQL another full interval to make progress.
    rewind_finished: bool = False


class HostRecovery:
    def __init__(
        self, db: Postgres, zk: Zookeeper, config: 'PgconsulConfig',
        replication_manager: ReplicationManager, slot_manager: ReplicationSlotManager,
        *, clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.db = db
        self.zk = zk
        self.config = config
        self.replication_manager = replication_manager
        self.slot_manager = slot_manager
        self.clock = clock
        self.recovery_state = RecoveryState()

    def reset(self) -> None:
        self.recovery_state = RecoveryState()

    def rewind_after_handoff(self, leader: str, timeline: int | None) -> None:
        self.recovery_state = RecoveryState(source=leader, cluster_leader=leader, cluster_timeline=timeline, pending_action='rewind')

    def _can_recover(self, zk_state: ZkState, db_state: DbState) -> bool:
        if not zk_state.alive or db_state.role == 'primary':
            return False
        if db_state.role is None:
            # dead_iter handles local startup until another host holds the leader lock.
            leader = zk_state.lock_holder
            return not db_state.alive and bool(leader) and leader != helpers.get_hostname()
        return True

    def tick(self, zk_state: ZkState, db_state: DbState) -> None:
        """Advance one recovery step. Only a verified stream can rejoin the sync group."""
        if not self._can_recover(zk_state, db_state):
            return

        now = self.clock()
        source = self._select_target(zk_state, now)
        if not source or source == helpers.get_hostname():
            return

        state = self._follow(source, zk_state)
        sql_available = db_state.role == 'replica'
        streaming = state.pending_action is None and sql_available and self._streams_from(db_state, source)
        manage_quorum = sql_available and not self.config.stream_from and not zk_state.switchover_in_progress
        if manage_quorum and not streaming:
            # Leave before a failed slot lock or rewind marker read can interrupt recovery.
            self.replication_manager.leave_sync_group()

        self.acquire_replication_source_slot_lock(source)
        running = db_state.running or self.db.is_postgresql_running()

        if running:
            state.next_start_at = None

        if state.pending_action is None and not state.rewind_finished:
            interrupted = helpers.is_op_destructive(self.zk.get_host_op())
            # interrupted or <after failover>
            if interrupted or (not running and self.db.role == 'primary'):
                state.pending_action = 'rewind'

        if state.pending_action is None:
            if running and sql_available:
                self._restore_wal(zk_state)
            if not running:
                self._start_replica(zk_state, now)
            elif streaming:
                state.progress = WalProgress()
                state.rewind_finished = False
                if manage_quorum or self.config.stream_from:
                    self._join_cluster(manage_quorum)
            elif sql_available and self.db.get_configured_primary_fqdn() != source:
                # After voting, SHOW may be empty even if the old recovery file names this source.
                self._repoint(zk_state, source)
            else:
                state.pending_action = self._check_progress(zk_state, sql_available, now)

        if state.pending_action is not None:
            self._stop_and_recover(zk_state, running)

    def _join_cluster(self, manage_quorum: bool) -> None:
        if self.config.start_pooler:
            self.db.ensure_pooler_started()
        if manage_quorum:
            self.replication_manager.enter_sync_group()
        self.slot_manager.handle_slots()

    def _select_target(self, zk_state: ZkState, now: float) -> str | None:
        source = self.config.stream_from
        state = self.recovery_state
        if source:
            if self.db.is_host_unreachable(source, check_primary=False):
                if state.stream_from_unreachable_since is None:
                    state.stream_from_unreachable_since = now
            else:
                state.stream_from_unreachable_since = None

        if zk_state.switchover_in_progress:
            return zk_state.switchover_candidate
        since = state.stream_from_unreachable_since
        source_available = since is None or now - since < self.config.primary_unavailability_timeout
        if source and source not in (helpers.get_hostname(), zk_state.lock_holder) and source_available:
            receiver = self.zk.get_host_wal_receiver(source)
            if receiver and receiver.status == 'streaming':
                return source
        return zk_state.lock_holder

    def _follow(self, source: str, zk_state: ZkState) -> RecoveryState:
        state = self.recovery_state
        if (
            state.source != source
            or state.cluster_leader != zk_state.lock_holder
            or state.cluster_timeline != zk_state.timeline
        ):
            self.recovery_state = RecoveryState(
                source=source,
                cluster_leader=zk_state.lock_holder,
                cluster_timeline=zk_state.timeline,
                stream_from_unreachable_since=state.stream_from_unreachable_since,
            )
        return self.recovery_state

    def _repoint(self, zk_state: ZkState, source: str) -> None:
        if zk_state.switchover_in_progress and self.db.is_host_unreachable(source, check_primary=False):
            return
        if self.db.repoint_replica_to(source):
            self.recovery_state.progress = WalProgress(self.clock())

    def _restore_wal(self, zk_state: ZkState) -> None:
        self.db.pg_wal_replay_resume()
        if zk_state.switchover_in_progress and self.config.primary_switch_disable_archive_restore:
            self.db.stop_restoring_wal()
        else:
            self.db.ensure_restoring_wal()

    def _check_progress(self, zk_state: ZkState, sql_available: bool, now: float) -> RecoveryAction | None:
        state = self.recovery_state
        replay_lsn = self.db.get_replay_diff() if sql_available else None
        startup_segment = None if sql_available else self.db.startup_wal_segment()
        restore_segment = read_restore_segment(self.config.restore_status_file)
        state.progress.observe(now, replay_lsn, startup_segment, restore_segment)
        if not zk_state.has_stable_leader:
            return None
        stalled = state.progress.timed_out(now, self.config.recovery_timeout)
        if stalled and self._source_unreachable():
            state.progress = WalProgress()
            return None
        if not sql_available:
            if not stalled:
                return None
            if not state.rewind_finished:
                return 'rewind'
            logging.warning('PostgreSQL startup stalled after pg_rewind. Planning resetup')
            return 'resetup'

        diverged, source_lsn = self.db.check_recovery_point(
            state.source, need_lsn=stalled and replay_lsn is not None,
            leader_timeline=zk_state.timeline if state.source == zk_state.lock_holder else None,
        )
        if diverged:
            if not state.rewind_finished:
                return 'rewind'
            logging.warning('WAL history still diverges after pg_rewind. Planning resetup')
            return 'resetup'
        if stalled and replay_lsn is not None and source_lsn is not None and source_lsn > replay_lsn:
            logging.warning('WAL replay stalled behind the replication source. Planning resetup')
            return 'resetup'
        return None

    def _start_replica(self, zk_state: ZkState, now: float) -> None:
        state = self.recovery_state
        if state.rewind_finished and not zk_state.has_stable_leader:
            return
        if state.next_start_at is not None and now < state.next_start_at:
            return
        timeout = self.config.recovery_timeout
        if state.progress.timed_out(now, timeout):
            if not state.rewind_finished:
                state.pending_action = 'rewind'
                return
            # A broken service command alone is not evidence that PGDATA needs rebuilding.
            start_in = min(timeout, 60)
            logging.error('PostgreSQL still has not started after pg_rewind. Retrying pg_start in %ss', start_in)
            state.next_start_at = now + start_in

        disable_restore = zk_state.switchover_in_progress and self.config.primary_switch_disable_archive_restore
        if not self.db.reset_wal_sources_stopped(disable_restore=disable_restore) or self.db.recovery_conf('create', state.source) != 0:
            logging.debug('Failed to change wal sources or recovery.conf')
            return
        # Keep the crash marker until the former primary has a standby configuration.
        if state.rewind_finished and not self.zk.delete_host_op():
            return
        if self.db.start_postgresql() != 0:
            logging.warning('PostgreSQL start failed. Will check the postmaster on the next iteration.')
        state.progress.start(self.clock())

    def _source_unreachable(self) -> bool:
        state = self.recovery_state
        return self.db.is_host_unreachable(state.source, check_primary=state.source == state.cluster_leader)

    def _stop_and_recover(self, zk_state: ZkState, running: bool) -> None:
        state = self.recovery_state
        if not zk_state.has_stable_leader:
            logging.info('Waiting for stable leadership and completion of switchover or failover before recovery')
            return
        if self._source_unreachable():
            logging.info('Waiting for recovery source %s to become reachable', state.source)
            return

        if state.pending_action == 'rewind' and state.rewind_attempts >= max(1, self.config.max_rewind_retries):
            logging.warning('pg_rewind reached the retry limit (%s). Planning resetup', state.rewind_attempts)
            state.pending_action = 'resetup'
        if not running and state.pending_action == 'rewind' and not self.db.prepare_rewind_source(state.source):
            logging.info('Waiting for a checkpoint on the current timeline of %s before pg_rewind', state.source)
            return

        self.db.pgpooler('stop')
        if running:
            logging.info('Stopping PostgreSQL before %s', 'pg_rewind' if state.pending_action == 'rewind' else 'resetup')
            if self.db.stop_postgresql(timeout=self.config.recovery_timeout) != 0:
                logging.warning('PostgreSQL stop failed. Will check the postmaster on the next iteration.')
            return

        if state.pending_action == 'resetup':
            Path(rewind_flag_path(self.config.working_dir)).touch()
            log_event('RESETUP', level='error')
            self.reset()
            return

        # A crash during pg_rewind can leave local files partially rewritten.
        if not self.zk.write_host_op('rewind', helpers.get_hostname()):
            logging.warning('Could not write the rewind marker to ZooKeeper. Will retry')
            return
        log_event('REWIND', detail=f'Starting pg_rewind from {state.source}', level='warning')
        if self.db.do_rewind(state.source) != 0:
            logging.error('Error while using pg_rewind. Will retry.')
            if not self._source_unreachable():
                state.rewind_attempts += 1
            return
        # Recheck the source, leader and timeline on the next tick before starting PostgreSQL.
        state.rewind_finished = True
        state.pending_action = None
        state.rewind_attempts = 0
        state.progress = WalProgress()

    def _streams_from(self, db_state: DbState, source: str | None) -> bool:
        receiver = db_state.wal_receiver
        if not source or not receiver or receiver.status != 'streaming' or receiver.sender_host != source:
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
