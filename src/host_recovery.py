"""Rejoin a host to the cluster one iteration at a time."""

import logging
import os
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Literal

from . import helpers
from .log_formatters import log_event
from .pg import Postgres
from .types import DbState, WalReceiverInfo, ZkState
from .zk import Zookeeper

if TYPE_CHECKING:
    from .main import PgconsulConfig


FAILOVER_IN_PROGRESS = ('creating_slots', 'promoting', 'checkpointing')


def has_stable_leader(zk_state: ZkState) -> bool:
    return bool(zk_state.lock_holder) and not zk_state.switchover_in_progress and zk_state.failover_state not in FAILOVER_IN_PROGRESS


def rewind_flag_path(working_dir: str) -> str:
    return os.path.join(working_dir, '.pgconsul_rewind_fail.flag')


def rewind_flag_is_set(working_dir: str) -> bool:
    return os.path.exists(rewind_flag_path(working_dir))


def receiver_streams_from(receiver: WalReceiverInfo | None, source: str | None) -> bool:
    return bool(receiver and source and receiver.status == 'streaming' and receiver.sender_host == source)


@dataclass
class WalProgress:
    # Monotonic time when we started waiting or last saw WAL advance.
    last_progress_at: float
    # Highest pg_last_wal_replay_lsn(), in bytes.
    replay_lsn: int | None = None
    # Furthest segment reported by the startup process while SQL is unavailable.
    startup_segment: str = ''
    # Last segment requested by restore_command and the timestamp of that request.
    restore_segment: str | None = None
    restore_mtime_ns: int | None = None

    def observe(self, now: float, replay_lsn: int | None, startup_segment: str | None) -> None:
        if replay_lsn is not None and (self.replay_lsn is None or replay_lsn > self.replay_lsn):
            self.replay_lsn = replay_lsn
            self.last_progress_at = now
        if startup_segment and startup_segment > self.startup_segment:
            self.startup_segment = startup_segment
            self.last_progress_at = now

    def restore_pending(self, now: float, status: tuple[str, int] | None) -> bool:
        if status is None:
            return False
        segment, mtime_ns = status
        # A first or unchanged request may still be in flight. A retry of the same WAL is not progress.
        first = self.restore_segment is None
        if not first and self.restore_segment != segment:
            self.last_progress_at = now
        pending = first or self.restore_mtime_ns == mtime_ns
        self.restore_segment = segment
        self.restore_mtime_ns = mtime_ns
        return pending


@dataclass
class RecoveryState:
    # Selected upstream and the leadership under which we checked it.
    source: str = ''
    cluster_leader: str | None = None
    cluster_timeline: int | None = None
    # Start of the current run of failed SQL probes to the configured cascading source.
    stream_from_unreachable_since: float | None = None
    # Observations for the current stall. None while streaming or before a successful repoint.
    progress: WalProgress | None = None
    # Earliest retry of pg_start after repeated exits without a postmaster.
    next_start_at: float | None = None
    # A decision to rewind survives the asynchronous stop of PostgreSQL.
    rewind_required: bool = False
    # Failed rewinds against a reachable source during this recovery.
    rewind_attempts: int = 0
    # A successful rewind gives PostgreSQL another full interval to make progress.
    rewind_finished: bool = False
    # Reason to request a rebuild once the postmaster has stopped.
    resetup_reason: str | None = None


class HostRecovery:
    def __init__(
        self, db: Postgres, zk: Zookeeper, config: 'PgconsulConfig', *, clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.db = db
        self.zk = zk
        self.config = config
        self.clock = clock
        self.recovery_state = RecoveryState()

    def reset(self) -> None:
        self.recovery_state = RecoveryState()

    def rewind_after_handoff(self, leader: str, timeline: int | None) -> None:
        self.recovery_state = RecoveryState(source=leader, cluster_leader=leader, cluster_timeline=timeline, rewind_required=True)

    def tick(
        self, zk_state: ZkState, db_state: DbState, *,
        rewind: Literal['running', 'succeeded', 'failed'] | None = None,
        streaming: bool | None = None,
    ) -> bool:
        """Advance one recovery step. Only a verified stream can rejoin the sync group."""
        if rewind is not None:
            self._finish_rewind(zk_state, rewind)
            return False
        if not zk_state.alive or db_state.role == 'primary':
            return False

        now = self.clock()
        source = self._select_target(zk_state, now)
        if not source or source == helpers.get_hostname():
            return False

        state = self._follow(source, zk_state)
        self.acquire_replication_source_slot_lock(source)

        sql_available = db_state.role == 'replica'
        start_pending = not sql_available and self.db.postgresql_start_pending()
        running = sql_available or db_state.running or self.db.is_postgresql_running()
        if not running and start_pending:
            return False

        if sql_available and state.progress is not None:
            # A failed stop may have left a healthy replica. Recheck the stall and any durable rewind marker.
            state.resetup_reason = None
            state.rewind_required = False
        if running:
            state.next_start_at = None

        if not state.rewind_finished and not state.rewind_required and not state.resetup_reason:
            state.rewind_required = helpers.is_op_destructive(self.zk.get_host_op()) or (not running and self.db.role == 'primary')

        if sql_available and not state.rewind_required:
            if streaming is None:
                streaming = self.streams_from(db_state, source)
            if streaming:
                self._restore_wal(zk_state, monitor=False)
                state.progress = None
                state.rewind_finished = False
                return True
            # After voting, SHOW may be empty even if the old recovery file names this source.
            if self.db.get_configured_primary_fqdn() != source:
                self._repoint(zk_state, source)
                return False

        if not state.rewind_required and not state.resetup_reason:
            if running:
                self._check_progress(zk_state, sql_available, now)
            else:
                self._start_replica(zk_state, now)

        if state.rewind_required or state.resetup_reason:
            self._stop_and_recover(zk_state, running)
        return False

    def _select_target(self, zk_state: ZkState, now: float) -> str | None:
        source = self.config.stream_from
        state = self.recovery_state
        if source:
            if not self.db.is_host_unreachable(source, check_primary=False):
                state.stream_from_unreachable_since = None
            elif state.stream_from_unreachable_since is None:
                state.stream_from_unreachable_since = now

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
        if state.source != source:
            state = self.recovery_state = RecoveryState(source=source, stream_from_unreachable_since=state.stream_from_unreachable_since)
        # Promoting the same source preserves WAL progress, but invalidates a prior rewind or rebuild decision.
        if (state.cluster_leader, state.cluster_timeline) != (zk_state.lock_holder, zk_state.timeline):
            state.cluster_leader = zk_state.lock_holder
            state.cluster_timeline = zk_state.timeline
            state.rewind_attempts = 0
            state.rewind_finished = False
            state.next_start_at = None
            state.resetup_reason = None
        return state

    def _repoint(self, zk_state: ZkState, source: str) -> None:
        self._restore_wal(zk_state, monitor=False)
        if zk_state.switchover_in_progress and self.db.is_host_unreachable(source, check_primary=False):
            return
        if self.db.repoint_replica_to(source):
            self.recovery_state.progress = WalProgress(self.clock())

    def _restore_wal(self, zk_state: ZkState, monitor: bool) -> None:
        self.db.pg_wal_replay_resume()
        if zk_state.switchover_in_progress and self.config.primary_switch_disable_archive_restore:
            self.db.stop_restoring_wal()
        else:
            self.db.ensure_restoring_wal(monitor=monitor)

    def _check_progress(self, zk_state: ZkState, sql_available: bool, now: float) -> None:
        state = self.recovery_state
        timeout = self.config.recovery_timeout
        progress = state.progress or WalProgress(now)
        replay_lsn = self.db.replay_lsn() if sql_available else None
        startup_segment = None if sql_available else self.db.startup_wal_segment()
        progress.observe(now, replay_lsn, startup_segment)
        pending = False
        if now - progress.last_progress_at >= timeout / 2:
            pending = progress.restore_pending(now, self.db.archive_restore_status())
        monitor = now - progress.last_progress_at >= timeout / 2
        if not monitor:
            progress.restore_segment = progress.restore_mtime_ns = None
        state.progress = progress

        # Keep local WAL replay working even when a remote probe fails.
        if sql_available:
            self._restore_wal(zk_state, monitor)
        else:
            self.db.set_restore_monitor(monitor)
        if not has_stable_leader(zk_state):
            return

        stalled = not pending and now - progress.last_progress_at >= timeout
        if stalled and self._source_unreachable():
            state.progress = None
            return
        if not stalled and (not sql_available or state.rewind_finished):
            return
        if not sql_available:
            if state.rewind_finished:
                state.resetup_reason = 'PostgreSQL startup stalled after pg_rewind'
            else:
                state.rewind_required = True
            return

        diverged, source_lsn = self.db.check_recovery_point(
            state.source, need_lsn=stalled and replay_lsn is not None,
            leader_timeline=zk_state.timeline if state.source == zk_state.lock_holder else None,
        )
        if diverged and state.rewind_finished:
            state.resetup_reason = 'WAL history still diverges after pg_rewind'
        elif diverged:
            state.rewind_required = True
        elif stalled and replay_lsn is not None and source_lsn is not None and source_lsn > replay_lsn:
            state.resetup_reason = 'WAL replay stalled behind the replication source'

    def _start_replica(self, zk_state: ZkState, now: float) -> None:
        state = self.recovery_state
        if state.next_start_at is not None and now < state.next_start_at:
            return
        timeout = self.config.recovery_timeout
        if state.progress is not None and now - state.progress.last_progress_at >= timeout:
            if not state.rewind_finished:
                state.rewind_required = True
                return
            # A broken service command alone is not evidence that PGDATA needs rebuilding.
            logging.error('PostgreSQL still has not started after pg_rewind. Retrying pg_start')
            state.next_start_at = now + min(timeout, 60)

        disable_restore = zk_state.switchover_in_progress and self.config.primary_switch_disable_archive_restore
        if not self.db.reset_wal_sources_stopped(disable_restore=disable_restore) or self.db.recovery_conf('create', state.source) != 0:
            return
        if not disable_restore:
            self.db.prepare_startup_restore_monitor()
        # Keep the crash marker until the former primary has a standby configuration.
        if state.rewind_finished and not self.zk.delete_host_op():
            return
        if self.db.request_postgresql_start(timeout) and state.progress is None:
            state.progress = WalProgress(self.clock())

    def _source_unreachable(self) -> bool:
        state = self.recovery_state
        return self.db.is_host_unreachable(state.source, check_primary=state.source == state.cluster_leader)

    def _leader_is_current(self, zk_state: ZkState) -> bool:
        # A cancelled switchover can invalidate the selected candidate without changing the leader or timeline.
        if self.zk.get_current_lock_holder() != zk_state.lock_holder or self.zk.get_timeline() != zk_state.timeline:
            return False
        current = self.zk.get_switchover_snapshot()
        return not current.switchover_in_progress and self.zk.get_failover_state() not in FAILOVER_IN_PROGRESS

    def _stop_and_recover(self, zk_state: ZkState, running: bool) -> None:
        state = self.recovery_state
        if not has_stable_leader(zk_state):
            logging.info('Waiting for stable leadership and completion of switchover or failover before recovery')
            return
        if self._source_unreachable():
            logging.info('Waiting for recovery source %s to become reachable', state.source)
            return

        if state.rewind_attempts >= max(1, self.config.max_rewind_retries):
            state.resetup_reason = f'pg_rewind failed {state.rewind_attempts} times'
        if not running and not state.resetup_reason and not self.db.prepare_rewind_source(state.source):
            logging.info('Waiting for a checkpoint on the current timeline of %s before pg_rewind', state.source)
            return
        if not self._leader_is_current(zk_state):
            logging.info('Leadership changed while preparing recovery. Waiting for the next iteration')
            return

        self.db.pgpooler('stop')
        if running:
            logging.info('Stopping PostgreSQL before %s', 'resetup' if state.resetup_reason else 'pg_rewind')
            if not self.db.request_postgresql_stop(self.config.recovery_timeout):
                state.resetup_reason = None
            return

        if state.resetup_reason:
            Path(rewind_flag_path(self.config.working_dir)).touch()
            log_event('RESETUP', detail=state.resetup_reason, level='error')
            self.reset()
            return

        # A crash during pg_rewind can leave local files partially rewritten.
        if not self.zk.write_host_op('rewind', helpers.get_hostname()):
            logging.warning('Could not write the rewind marker to ZooKeeper. Will retry')
            return
        log_event('REWIND', detail=f'Starting pg_rewind from {state.source}', level='warning')
        self.db.request_rewind(state.source)

    def _finish_rewind(self, zk_state: ZkState, result: str) -> None:
        state = self.recovery_state
        if result == 'running':
            logging.info('Waiting for pg_rewind from %s to finish', state.source)
            return
        if not has_stable_leader(zk_state) or state.cluster_leader != zk_state.lock_holder or state.cluster_timeline != zk_state.timeline:
            # Keep the operation marker so the next leader's history will be checked.
            self.reset()
            return
        if result == 'failed':
            if not self._source_unreachable():
                state.rewind_attempts += 1
            return
        self.recovery_state = RecoveryState(
            source=state.source, cluster_leader=state.cluster_leader, cluster_timeline=state.cluster_timeline,
            rewind_finished=True, stream_from_unreachable_since=state.stream_from_unreachable_since,
        )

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
