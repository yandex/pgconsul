"""
Pg wrapper module. Postgres class defined here.
"""
# encoding: utf-8

import contextlib
from dataclasses import dataclass
import json
import logging
from functools import partial
import os
import re
import shlex
import signal
import selectors
import socket
import struct
import subprocess
import tempfile
import time
from typing import Callable, Literal

import psycopg2
from psycopg2.sql import SQL, Identifier

from . import helpers
from .command_manager import CommandManager
from .exceptions import PostgresConnectionError, PostgresConnectionTimeout
from .types import DbState, ReplicaInfo, ReplicaInfos, ReplicationState, WalReceiverInfo
from configparser import RawConfigParser

DEC2INT_TYPE = psycopg2.extensions.new_type(
    psycopg2.extensions.DECIMAL.values, 'DEC2INT', lambda value, curs: int(value) if value is not None else None
)

TRANSIENT_ERRORS = {
    'FATAL:  the database system is starting up',
    'FATAL:  the database system is shutting down',
    'FATAL:  the database system is not yet accepting connections',
    'DETAIL:  Consistent recovery state has not been yet reached',
}

psycopg2.extensions.register_type(DEC2INT_TYPE)


def lsn_value(lsn: str) -> int:
    high, low = lsn.split('/')
    return (int(high, 16) << 32) + int(low, 16)


def _timeline_forks(history: str, timeline: int) -> dict[int, int] | None:
    """Only a complete history can establish that a timeline is missing."""
    forks: dict[int, int] = {}
    previous_timeline = previous_lsn = 0
    for line in history.splitlines():
        if not line.strip() or line.lstrip().startswith('#'):
            continue
        fields = line.split(None, 2)
        if len(fields) < 2 or not fields[0].isdecimal() or not re.fullmatch(r'[0-9A-Fa-f]{1,8}/[0-9A-Fa-f]{1,8}', fields[1]):
            return None
        parent, fork = int(fields[0]), lsn_value(fields[1])
        if not previous_timeline < parent < timeline or fork < previous_lsn:
            return None
        forks[parent] = fork
        previous_timeline, previous_lsn = parent, fork
    return forks if 1 in forks else None


def _get_names(cur):
    return [r[0].lower() for r in cur.description]


def _plain_format(cur):
    names = _get_names(cur)
    for row in cur.fetchall():
        yield dict(zip(names, tuple(row)))


def wait_async_operation(conn, deadline: float, *, send_only: bool = False) -> None:
    """Wait for completion, or just flush the query when send_only is set."""
    while True:
        state = conn.poll()
        if state == psycopg2.extensions.POLL_OK:
            return
        if state == psycopg2.extensions.POLL_READ:
            if send_only:
                return
            events = selectors.EVENT_READ
        elif state == psycopg2.extensions.POLL_WRITE:
            events = selectors.EVENT_WRITE
        else:
            raise psycopg2.OperationalError('Unexpected asynchronous libpq state')

        timeout = deadline - time.monotonic()
        if timeout <= 0:
            raise TimeoutError('PostgreSQL asynchronous operation timed out')

        with selectors.DefaultSelector() as selector:
            selector.register(conn.fileno(), events)
            if not selector.select(timeout):
                raise TimeoutError('PostgreSQL asynchronous operation timed out')


@dataclass
class PostgresConfig:
    conn_string: str
    use_lwaldump: bool
    working_dir: str
    recovery_filepath: str
    use_replication_slots: bool
    standalone_pooler: bool
    pooler_conn_timeout: float
    pooler_addr: str
    pooler_port: int
    postgres_timeout: float
    iteration_timeout: float
    append_primary_conn_string: str = ''
    wals_to_upload: int = 20

    @property
    def db_state_path(self):
        return '%s/.pgconsul_db_state.cache' % self.working_dir


class Postgres(object):
    """
    Postgres class
    """

    DISABLED_ARCHIVE_COMMAND = '/bin/false'
    RESTORE_STATUS_FILE = '.pgconsul_wal_restore'
    # File presence enables monitoring even before SQL is available.
    # Atomic rename keeps the segment and mtime from the same restore attempt.
    RESTORE_PREFIX = (
        f'if [ -f {RESTORE_STATUS_FILE} ]; then case "%f" in *.history) ;; '
        f'*) echo "%f" > {RESTORE_STATUS_FILE}.tmp && mv -f {RESTORE_STATUS_FILE}.tmp {RESTORE_STATUS_FILE} ;; esac; fi; '
    )
    DISABLED_RESTORE_COMMAND = RESTORE_PREFIX + 'false'
    LOCAL_CONNECT_TIMEOUT_INITIAL = 1
    LOCAL_CONNECT_TIMEOUT_MAX = 10

    def __init__(self, config: PostgresConfig, cmd_manager: CommandManager):
        self.config = config
        self._cmd_manager = cmd_manager
        self.conn_local: psycopg2.extensions.connection | None = None
        self._wals_to_upload = self.config.wals_to_upload
        self.role: str | None = None
        self.pgdata = ''
        # pg is either running or stopped, not starting or stopping
        self.terminal_state: bool = True
        self._conn_timeout_count = 0
        self._rewind_source_checkpoint: tuple[str, int] | None = None
        self._postgres_options: tuple[str, list[str]] | None = None
        self._base_conn_string = self._strip_connect_timeout(config.conn_string)
        self._offline_detect_pgdata()
        self.reconnect()

    def _create_cursor(self):
        if self.conn_local:
            try:
                cursor = self.conn_local.cursor()
                cursor.execute('SELECT 1;')
                return cursor
            except psycopg2.Error:
                logging.debug('Error creating cursor, reconnecting', exc_info=True)
                self.reconnect()
        else:
            # No active connection — reconnect; reconnect() raises
            # PostgresConnectionError if it cannot restore the connection.
            self.reconnect()
        if self.conn_local is None:
            raise PostgresConnectionError('Local conn is dead')
        return self.conn_local.cursor()

    def _exec_query(self, query, **kwargs):
        cur = self._create_cursor()
        try:
            cur.execute(query, kwargs)
        except psycopg2.OperationalError as exc:
            self.close()
            raise PostgresConnectionError(str(exc)) from exc
        return cur

    def _get(self, query, **kwargs):
        with contextlib.closing(self._exec_query(query, **kwargs)) as cur:
            records = list(_plain_format(cur))
            return records

    def _exec_without_result(self, query):
        """Execute a query, ignoring the result.

        Raises:
            PostgresConnectionError: if the DB connection is lost.
        """
        self._exec_query(query)
        return True

    def _get_data_from_control_file(self, parameter, preproc=None, log=True):
        """
        Run pg_controldata and grep it's output
        """
        return self._cmd_manager.get_control_parameter(self.pgdata, parameter, preproc, log)

    def get_timeline(self):
        return self._get_data_from_control_file('Latest checkpoint.s TimeLineID', preproc=int, log=False)

    def get_database_cluster_state(self):
        return self._get_data_from_control_file('Database cluster state')

    def get_data_page_checksum_version(self):
        return self._get_data_from_control_file('Data page checksum version', preproc=int)

    def get_wal_log_hints_settings(self):
        return self._get_data_from_control_file('wal_log_hints setting')

    def _local_conn_string_get_port(self):
        for param in self.config.conn_string.split():
            key, value = param.strip().split('=')
            if key == 'port':
                port = value
                break
        else:
            port = '5432'
        return port

    def _offline_detect_pgdata(self):
        """
        Try to find pgdata and version parameter from list_clusters command by port
        """
        try:
            found_cluster = False
            need_port = self._local_conn_string_get_port()
            rows = self._cmd_manager.list_clusters()
            logging.debug(rows)
            for row in rows:
                if not row:
                    continue
                version, _, port, pgstate, _, pgdata, _ = row.split()
                if port != need_port:
                    continue
                if found_cluster:
                    logging.error('Found more than one cluster on %s port', need_port)
                    return
                self.role = 'replica' if 'recovery' in pgstate else 'primary'
                self.pgdata = pgdata
                found_cluster = True
        except Exception:
            logging.exception('Error getting database state')

    def get_replication_slots(self) -> list[str]:
        """Get names of all replication slots.

        Raises:
            PostgresConnectionError: if the DB connection is lost.
        """
        rows = self._get('SELECT slot_name FROM pg_replication_slots')
        return [r['slot_name'] for r in rows]

    def _get_pg_version(self) -> int:
        res = self._exec_query('SHOW server_version_num')
        return int(res.fetchone()[0])

    def get_wal_removed_invalidated_slots(self) -> list[str]:
        if self._get_pg_version() < 180000:
            return []
        rows = self._get(
            "SELECT slot_name FROM pg_replication_slots "
            "WHERE NOT active "
            "AND invalidation_reason = 'wal_removed' "
            "AND slot_type = 'physical'"
        )
        return [r['slot_name'] for r in rows]

    def _create_replication_slot(self, slot_name):
        logging.debug('ACTION. Creating slot %s.', slot_name)
        query = f"SELECT pg_create_physical_replication_slot('{slot_name}', true)"
        return self._exec_without_result(query)

    def _drop_replication_slot(self, slot_name):
        logging.debug('ACTION. Dropping slot %s.', slot_name)
        query = f"SELECT pg_drop_replication_slot('{slot_name}')"
        return self._exec_without_result(query)

    @staticmethod
    def _strip_connect_timeout(conn_string: str) -> str:
        """Remove a configured timeout so reconnect() can apply its backoff."""
        return ' '.join(
            part for part in conn_string.split()
            if part.partition('=')[0].lower() != 'connect_timeout'
        )

    def _get_current_connect_timeout(self) -> int:
        return min(
            self.LOCAL_CONNECT_TIMEOUT_INITIAL * (2 ** self._conn_timeout_count),
            self.LOCAL_CONNECT_TIMEOUT_MAX,
        )

    def _log_connection_timeout_diagnostics(self, connect_timeout: int) -> None:
        prefix = 'Connection timeout diagnostics:'
        try:
            pg_status = self.get_postgresql_status()
            logging.warning('%s pg_status=%s', prefix, pg_status)
        except Exception:
            logging.warning('%s could not get pg_status', prefix, exc_info=True)

        try:
            with open('/proc/loadavg', 'r') as fobj:
                logging.warning(
                    '%s loadavg=%s cpu_count=%s',
                    prefix,
                    fobj.read().strip(),
                    os.cpu_count() or 'unknown',
                )
        except Exception:
            pass

        for pressure_file in ('/proc/pressure/cpu', '/proc/pressure/io'):
            try:
                with open(pressure_file, 'r') as fobj:
                    logging.warning('%s %s=%s', prefix, pressure_file, fobj.read().strip())
            except Exception:
                pass

        logging.warning(
            '%s conn_timeout_count=%d current_timeout=%d',
            prefix,
            self._conn_timeout_count,
            connect_timeout,
        )

    def reconnect(self):
        """
        Reestablish connection with local PostgreSQL.

        Raises PostgresConnectionTimeout when libpq reports a timeout.
        """
        self.close()
        logging.debug('Trying to reconnect to postgres')
        connect_timeout = self._get_current_connect_timeout()
        conn_string = f'{self._base_conn_string} connect_timeout={connect_timeout}'.strip()
        try:
            self.conn_local = psycopg2.connect(conn_string)
            self.conn_local.autocommit = True
            self._conn_timeout_count = 0
            self.role = self.get_role()
            self.pgdata = self._get_pgdata_path()
            self.terminal_state = True
        except psycopg2.OperationalError as err:
            logging.exception('Could not connect to "%s".', conn_string)
            self.conn_local = None
            is_transient = any(e in str(err) for e in TRANSIENT_ERRORS)
            if is_transient:
                self.terminal_state = False
            else:
                self.terminal_state = True
            if not is_transient and 'timeout' in str(err).lower():
                self._conn_timeout_count += 1
                self._log_connection_timeout_diagnostics(connect_timeout)
                raise PostgresConnectionTimeout(self._conn_timeout_count) from err
        except PostgresConnectionTimeout:
            raise
        except PostgresConnectionError:
            # _get_pgdata_path failed after connection was established
            logging.exception('Could not get pgdata path after reconnect to "%s".', self.config.conn_string)
            self.conn_local = None

    def re_init(self):
        """
        Reinit db connection
        """
        try:
            if not self.is_alive():
                logging.error(
                    'Could not get data from PostgreSQL. Seems, '
                    'that it is dead. Getting last role from cached '
                    'file. And trying to reconnect.'
                )
                prev_state = self.get_prev_state()
                if prev_state:
                    self.role = prev_state.role
                    self.pgdata = prev_state.pgdata
                else:
                    self._offline_detect_pgdata()
                self.reconnect()
        except Exception:
            logging.exception('Unexpected error during db.re_init')

    def close(self):
        """
        Closes current connection in any state
        """
        logging.debug('Closing connection to PG')
        if self.conn_local:
            try:
                self.conn_local.close()
            except psycopg2.OperationalError as err:
                logging.warning('failed to close old connection: %s', err)
        self.conn_local = None

    def _collect_db_state(self, data: DbState) -> None:
        """Collect detailed DB state fields.

        Called only when the liveness probe confirms DB is alive.
        Raises PostgresConnectionError on connection loss — propagates to
        run_iteration() (ADR-0001 / ADR-0002 §1).
        """
        data.role = self.role = self.get_role()
        data.pgdata = self.pgdata = self._get_pgdata_path()
        data.opened = self.pgpooler('status')[1]
        data.timeline = self.get_timeline()
        data.wal_receiver = self._get_wal_receiver_info()

        if data.role == 'primary':
            data.replics_info = self.get_replics_info('primary')
            data.replication_state = self.get_replication_state()
            data.sessions_ratio = self.get_sessions_ratio()
        elif data.role == 'replica':
            data.primary_fqdn = self.get_primary_fqdn()
            data.replics_info = self.get_replics_info('replica')

        #
        # Re-check liveness: DB may die while we were collecting state.
        # It can lead to unpredictable results if we proceed with stale data.
        #
        data.alive = self.is_alive()

    def get_state(self) -> DbState:
        """Get current database state.

        Uses is_alive_and_in_terminal_state() as a liveness probe (allowed to
        swallow exceptions per ADR-0001, like reconnect()). If the DB is alive,
        delegates to _collect_db_state() which raises PostgresConnectionError
        on connection loss — propagates to run_iteration() (ADR-0002 §1).
        """
        data = DbState.from_dict({'alive': False})
        is_db_alive, terminal_state = self.is_alive_and_in_terminal_state()
        if terminal_state:
            data.running = is_db_alive
            data.alive = is_db_alive
        else:
            data.running = True
            data.alive = False

        if data.alive:
            self._collect_db_state(data)

        if not data.alive:
            logging.error('PostgreSQL is dead')
            data.role = None

        if data.alive:
            self.save_state(data)

        return data

    def save_state(self, data: DbState) -> None:
        try:
            with open(self.config.db_state_path, 'w') as fh:
                fh.write(json.dumps(data.to_dict()))
        except IOError:
            logging.warning('Could not write db state cache file. Skipping it.')

    def get_prev_state(self) -> DbState | None:
        try:
            with open(self.config.db_state_path, 'r') as fh:
                state = json.loads(fh.read())
        except IOError:
            logging.warning('Could not read db state cache file. No previous state.')
            return None
        except json.JSONDecodeError:
            logging.warning('Invalid db state cache file content. No previous state.')
            return None
        if not isinstance(state, dict) or any(f not in state for f in ('role', 'pgdata')):
            logging.warning('role or pgdata field missed in cached state. No previous state.')
            return None
        return DbState.from_dict(state)

    def is_alive(self):
        return self.is_alive_and_in_terminal_state()[0]

    def is_alive_and_in_terminal_state(self):
        """
        Check that postgresql is alive.
        Returns (is_alive, is_terminal_state) where is_terminal_state=False means
        PostgreSQL is starting up or shutting down (non-terminal / transient state).
        """
        try:
            # In order to check that postgresql is really alive
            # we need to drop current connection and establish a new one
            self.reconnect()
            res = self._exec_query('SELECT 42;').fetchone()
            return len(res) > 0, True
        except PostgresConnectionTimeout:
            raise
        except (PostgresConnectionError, psycopg2.Error):
            # Liveness probe (ADR-0001): catch only DB errors, not code bugs.
            logging.debug('Error checking alive/running state', exc_info=True)
            return False, self.terminal_state

    def get_role(self) -> str:
        """
        Get role of local postgresql (replica or primary).
        Raises PostgresConnectionError if the database is unavailable.
        """
        res = self._exec_query('SELECT pg_is_in_recovery();')
        if res.fetchone()[0]:
            return 'replica'
        else:
            return 'primary'

    def _get_pgdata_path(self):
        """
        Get local pg_data
        """
        res = self._exec_query('SHOW data_directory;').fetchone()
        return res[0]

    def get_replics_info(self, role: str) -> ReplicaInfos:
        """Get replicas from pg_stat_replication.

        Raises:
            PostgresConnectionError: if the DB connection is lost.
        """
        current_lsn = {'primary': 'pg_current_wal_lsn()', 'replica': 'pg_last_wal_replay_lsn()'}
        wal_func = {
            'current_lsn': current_lsn[role],
            'diff_lsn': 'pg_wal_lsn_diff',
            'app_name': 'pg_receivewal',
            'sent_lsn': 'sent_lsn',
            'write_lsn': 'write_lsn',
            'replay_lsn': 'replay_lsn',
        }
        replay_lag = 'COALESCE(1000*EXTRACT(epoch from replay_lag), 0)::bigint AS replay_lag_msec,'
        query = """SELECT pid, application_name,
                    client_hostname, client_addr, state,
                sent_lsn::text AS sent_lsn,
                write_lsn::text AS write_lsn,
                replay_lsn::text AS replay_lsn,
                {current_lsn}
                    AS primary_location,
                {diff_lsn}({current_lsn}, {sent_lsn})
                    AS sent_location_diff,
                {diff_lsn}({current_lsn}, {write_lsn})
                    AS write_location_diff,
                {diff_lsn}({current_lsn},
                    {replay_lsn})
                    AS replay_location_diff,
                {replay_lag}
                extract(epoch from backend_start)::bigint AS backend_start_ts,
                (1000*extract(epoch from reply_time))::bigint AS reply_time_ms,
                sync_state FROM pg_stat_replication
                WHERE application_name != 'pg_basebackup'
                AND application_name != '{app_name}'
                AND state = 'streaming'""".format(
            current_lsn=wal_func['current_lsn'],
            diff_lsn=wal_func['diff_lsn'],
            app_name=wal_func['app_name'],
            sent_lsn=wal_func['sent_lsn'],
            write_lsn=wal_func['write_lsn'],
            replay_lag=replay_lag,
            replay_lsn=wal_func['replay_lsn'],
        )
        return [ReplicaInfo.from_dict(row) for row in self._get(query)]

    def _get_wal_receiver_info(self) -> WalReceiverInfo | None:
        """Get wal_receiver info from pg_stat_wal_receiver.

        Raises:
            PostgresConnectionError: if the DB connection is lost.
        """
        query = """SELECT pid, status, slot_name,
                   COALESCE(1000*EXTRACT(epoch FROM last_msg_receipt_time), 0)::bigint AS last_msg_receipt_time_msec,
                   conninfo, sender_host FROM pg_stat_wal_receiver"""
        result = self._get(query)
        if result:
            return WalReceiverInfo.from_dict(result[0])
        return None

    def get_replication_state(self) -> ReplicationState:
        """Get replication type (sync/async).

        Raises:
            PostgresConnectionError: if the DB connection is lost.
        """
        res = self._exec_query('SHOW synchronous_standby_names;').fetchone()
        if res[0] == '':
            return ReplicationState(mode='async', synchronous_standby_names=None)
        return ReplicationState(mode='sync', synchronous_standby_names=res[0])

    def get_sessions_ratio(self):
        """Get ratio of active sessions/max sessions (in percents).

        Raises:
            PostgresConnectionError: if the DB connection is lost.
        """
        cur = self._exec_query("SELECT count(*) FROM pg_stat_activity WHERE state!='idle';")
        cur = cur.fetchone()[0]
        max_sessions = self._exec_query('SHOW max_connections;').fetchone()[0]
        return (cur / int(max_sessions)) * 100

    def lwaldump(self):
        """Protected from kill -9 postgres"""
        query = """SELECT pg_wal_lsn_diff(
                public.lwaldump(),
                '0/00000000')::bigint"""
        return self._exec_query(query).fetchone()[0]

    def get_wal_receive_lsn(self):
        """Get WAL receive LSN as an integer offset.

        Raises:
            PostgresConnectionError: if the DB connection is lost.
        """
        if self.config.use_lwaldump:
            return self.lwaldump()
        query = """SELECT pg_wal_lsn_diff(
                pg_last_wal_receive_lsn(),
                '0/00000000')::bigint"""
        return self._exec_query(query).fetchone()[0]

    def check_walsender(self, replics_info: ReplicaInfos, holder_fqdn):
        """Check walsender in sync state and sync holder is same."""
        if not replics_info:
            return True
        holder_app_name = helpers.app_name_from_fqdn(holder_fqdn)
        for replica in replics_info:
            if replica.require('sync_state') == 'sync' and replica.require('application_name') != holder_app_name:
                logging.warning('It seems sync replica and sync replica holder are different. Killing walsender.')
                try:
                    os.kill(int(replica.require('pid')), signal.SIGTERM)
                except (ValueError, ProcessLookupError, PermissionError) as exc:
                    logging.error('Failed to kill walsender: %s', repr(exc))
                break
        return True

    def check_walreceiver(self) -> bool:
        """Check if walreceiver is running via pg_stat_wal_receiver.

        Raises:
            PostgresConnectionError: if the DB connection is lost.
        """
        cur = self._exec_query('SELECT pid FROM pg_stat_wal_receiver WHERE status = \'streaming\'')
        return bool(cur.fetchall())

    @contextlib.contextmanager
    def _remote_cursor(self, hostname: str, deadline: float, *, replication: bool = False):
        options = {'replication': 'true'} if replication else {}
        try:
            conn = psycopg2.connect(f'{self.config.append_primary_conn_string} host={hostname}', async_=True, **options)
            with contextlib.closing(conn):
                wait_async_operation(conn, deadline)
                with contextlib.closing(conn.cursor()) as cursor:
                    yield cursor
        except (psycopg2.OperationalError, TimeoutError) as exc:
            raise PostgresConnectionError(f'Could not query WAL source {hostname}: {exc}') from exc

    @staticmethod
    def _identify_system(cursor, deadline: float) -> tuple[int, int]:
        cursor.execute('IDENTIFY_SYSTEM')
        wait_async_operation(cursor.connection, deadline)
        _, timeline, position, _ = cursor.fetchone()
        return int(timeline), lsn_value(position)

    def get_source_wal_position(self, hostname: str) -> tuple[int, int]:
        deadline = time.monotonic() + self.config.iteration_timeout
        with self._remote_cursor(hostname, deadline, replication=True) as cursor:
            return self._identify_system(cursor, deadline)

    def check_recovery_point(
        self, hostname: str, *, need_lsn: bool = False, leader_timeline: int | None = None,
    ) -> tuple[bool, int | None]:
        """Return confirmed divergence and the source LSN if safe to compare."""
        # A checkpoint or receiver timeline can differ from the timeline of applied WAL.
        with contextlib.closing(self._exec_query('''
            SELECT min_recovery_end_timeline, min_recovery_end_lsn
            FROM pg_catalog.pg_control_recovery()
            WHERE pg_catalog.pg_is_in_recovery() AND min_recovery_end_timeline > 0
        ''')) as cursor:
            recovery_point = cursor.fetchone()
        if not recovery_point:
            return False, self.get_source_wal_position(hostname)[1] if need_lsn else None
        local_timeline, local_lsn = recovery_point

        deadline = time.monotonic() + self.config.iteration_timeout
        with self._remote_cursor(hostname, deadline, replication=True) as cursor:
            timeline, source_lsn = self._identify_system(cursor, deadline)
            if local_timeline == timeline:
                return False, source_lsn
            if local_timeline > timeline:
                # A cascading source may still be catching up to the new timeline.
                if timeline != leader_timeline:
                    return False, None
                return True, source_lsn
            cursor.execute(f'TIMELINE_HISTORY {timeline}')
            wait_async_operation(cursor.connection, deadline)
            _, content = cursor.fetchone()

        history = content if isinstance(content, str) else bytes(content).decode('ascii', errors='replace')
        forks = _timeline_forks(history, timeline)
        if forks is None:
            logging.warning('Invalid history for timeline %s on %s', timeline, hostname)
            return False, None
        fork = forks.get(local_timeline)
        diverged = fork is None or lsn_value(local_lsn) > fork
        if diverged:
            logging.warning('Recovery point %s on timeline %s diverges from %s on timeline %s', local_lsn, local_timeline, hostname, timeline)
        return diverged, source_lsn

    def prepare_rewind_source(self, hostname: str) -> bool:
        deadline = time.monotonic() + self.config.iteration_timeout
        with self._remote_cursor(hostname, deadline) as cursor:
            if cursor.connection.server_version >= 160000:
                return True
            cursor.execute('SELECT timeline_id, pg_is_in_recovery() FROM pg_control_checkpoint()')
            wait_async_operation(cursor.connection, deadline)
            checkpoint_timeline, in_recovery = cursor.fetchone()

            actual_timeline, _ = self.get_source_wal_position(hostname)
            if checkpoint_timeline == actual_timeline:
                return True
            key = (hostname, actual_timeline)
            if in_recovery or self._rewind_source_checkpoint == key:
                return False

            logging.info('Requesting a checkpoint on %s for timeline %s', hostname, actual_timeline)
            cursor.execute('CHECKPOINT')
            # The next iteration checks the checkpoint timeline independently.
            wait_async_operation(cursor.connection, deadline, send_only=True)
            self._rewind_source_checkpoint = key
            return False

    def is_ready_for_pg_rewind(self):
        """
        Check if pg_rewind could be used on local postgresql
        """
        res = self.get_data_page_checksum_version()
        if res:
            logging.info("Checksums are enabled, host is ready for pg_rewind.")
            return True

        res = self.get_wal_log_hints_settings()
        if res == 'on':
            logging.info("Checksums are disabled but wal_log_hints = on, host is ready for pg_rewind.")
            return True

        logging.error("Checksums or wal_log_hints should be enabled for pg_rewind to work properly.")
        return False

    def get_replay_diff(self, diff_from='0/00000000'):
        """Get WAL replay LSN diff from the given base LSN.

        Raises:
            PostgresConnectionError: if the DB connection is lost.
        """
        query = f"""SELECT pg_wal_lsn_diff(
                pg_last_wal_replay_lsn(),
                '{diff_from}')::bigint"""
        return self._exec_query(query).fetchone()[0]

    def get_primary_fqdn(self) -> str | None:
        # Single source for primary FQDN: runtime primary_conninfo takes priority
        # (more reliable than stale recovery.conf), recovery.conf is used as a fallback.
        # PostgresConnectionError from _get_param_value propagates to run_iteration().
        primary_fqdn = helpers.extract_host(self._get_param_value('primary_conninfo'))
        logging.debug('Primary FQDN: %s', primary_fqdn)
        return primary_fqdn or self.recovery_conf('get_primary')

    def get_configured_primary_fqdn(self) -> str | None:
        return helpers.extract_host(self._get_param_value('primary_conninfo'))

    def repoint_replica_to(self, hostname: str) -> bool | None:
        """Return the reload result, or None if generating recovery.conf failed."""
        if self.recovery_conf('create', hostname) != 0:
            return None
        self._exec_query('ALTER SYSTEM RESET primary_conninfo')
        self._exec_query('ALTER SYSTEM RESET primary_slot_name')
        return self.reload()

    def recovery_conf(self, action, primary_host=None) -> str | None:
        """
        Perform recovery conf action (create, remove, get_primary)
        """
        recovery_filepath = os.path.join(self.pgdata, self.config.recovery_filepath)

        if action == 'create':
            res = self._cmd_manager.generate_recovery_conf(recovery_filepath, primary_host)
            return res
        elif action == 'remove':
            cmd = 'rm -f ' + recovery_filepath
            return helpers.subprocess_call(cmd)
        else:
            if os.path.exists(recovery_filepath):
                with open(recovery_filepath, 'r') as recovery_file:
                    for i in recovery_file.read().split('\n'):
                        if 'primary_conninfo' in i:
                            return helpers.extract_host(i)
            return None

    def promote(self) -> bool:
        """
        Make local postgresql primary
        """
        # TODO : potential split brain here in this case:
        # 1. We requested for switchover
        # 2. Host A was chosen to become a new primary
        # 3. Host A promote took too much time, so old primary decided to rollback switchover
        # 4. After switchover rollback and old primary returned back as a primary promote finished
        # 5. In the end we have old primary with open pooler and host A as a primary with open pooler.

        # We need to stop archiving WAL and resume after promote
        # to prevent wrong history file in archive in case of failure
        if not self.stop_archiving_wal():
            logging.error('ACTION-FAILED. Could not stop archiving WAL')
            return False

        # We need to resume replaying WAL before promote
        self.pg_wal_replay_resume()

        logging.info('ACTION. Starting promote')
        promoted = self._cmd_manager.promote(self.pgdata) == 0
        if promoted:
            if not self.resume_archiving_wal():
                logging.error('ACTION-FAILED. Could not resume archiving WAL')
            if self._wait_for_primary_role():
                self._upload_wals()
        return promoted

    def _wait_for_primary_role(self):
        """
        Wait until promotion succeeds.

        Post-promote critical section (ADR-0002 §2): promote() has already run.
        get_role() raises PostgresConnectionError on connection loss (ADR-0001);
        we absorb it here (return False, skip WAL upload) rather than propagate
        through promote() and mislead callers.
        """
        try:
            role = self.get_role()
            while role != 'primary':
                logging.info('Our role should be primary but we are now "%s".', role)
                logging.info('Waiting %.1f second(s) to become primary.', self.config.iteration_timeout)
                time.sleep(self.config.iteration_timeout)
                role = self.get_role()
        except PostgresConnectionError:
            logging.warning('Lost DB connection while waiting for primary role; skipping WAL upload', exc_info=True)
            return False

        return True

    def _upload_wals(self):
        """
        Upload WAL files that were not archived during promote.
        """
        if self.conn_local is None:
            logging.error("No database connection for WAL upload")
            return

        logging.info("Starting WAL upload after promote")
        # Promote is already done; WAL upload failure is non-fatal.
        try:
            wals_to_upload = self._wals_to_upload
            logging.debug(f"Will upload up to {wals_to_upload} WAL files")

            with self.conn_local.cursor() as cur:
                cur.execute("SELECT pg_walfile_name(pg_current_wal_lsn())")
                current_wal = cur.fetchone()[0]
                logging.info(f"Current WAL file: {current_wal}")

                cur.execute("SHOW archive_command")
                archive_command = cur.fetchone()[0]
                logging.debug(f"Original archive_command: {archive_command}")
                cur.execute("SHOW data_directory")
                pgdata = cur.fetchone()[0]
                logging.info(f"PostgreSQL data_directory: {pgdata}")

            wals = os.listdir('{pgdata}/pg_wal/'.format(pgdata=pgdata))
            logging.debug(f"Found {len(wals)} files in WAL directory")
            wals.sort()
            wals_to_upload_list = []
            skipped_non_wal = []
            for wal in wals:
                if wal < current_wal:
                    try:
                        struct.unpack('>3I', bytearray.fromhex(wal))
                        wals_to_upload_list.append(wal)
                        logging.debug(f"WAL file eligible for upload: {wal}")
                    except (struct.error, ValueError) as e:
                        skipped_non_wal.append(wal)
                        logging.debug(f"Skipping non-WAL file (invalid format): {wal} - {e}")
                        continue

            logging.info(f"Found {len(wals_to_upload_list)} WAL files to upload (skipped {len(skipped_non_wal)} non-WAL files)")

            wals_to_upload_list = wals_to_upload_list[-wals_to_upload:]
            logging.info(f"Selected last {len(wals_to_upload_list)} WAL files for upload")

            for i, wal in enumerate(wals_to_upload_list, 1):
                path = '{pgdata}/pg_wal/{wal}'.format(pgdata=pgdata, wal=wal)
                cmd = archive_command.replace('%p', path).replace('%f', wal)
                logging.info(f"[{i}/{len(wals_to_upload_list)}] Uploading WAL: {wal}")
                helpers.subprocess_call(cmd)

            logging.info("WAL upload completed successfully")
        except Exception as error_message:
            # Broad catch is intentional: promote() already succeeded at this point.
            # Any exception here must not propagate — callers check promote()'s return
            # value; an unhandled exception would mask a successful promote.
            logging.error(f"WAL upload failed with error: {error_message}", exc_info=True)

    def pgpooler(self, action):
        """
        Start/stop/status pooler wrapper
        """
        if action == 'stop':
            if self._get_pooler_status():
                return True
            res = self._cmd_manager.stop_pooler()
        elif action == 'status':
            if self.config.standalone_pooler:
                try:
                    sock = socket.create_connection((self.config.pooler_addr, self.config.pooler_port), self.config.pooler_conn_timeout)
                    sock.close()
                    return True, True
                except socket.error:
                    return False, not self._get_pooler_status()
            else:
                res = not self._get_pooler_status()
                return res, res
        elif action == 'start':
            if not self._get_pooler_status():
                return True
            res = self._cmd_manager.start_pooler()
        else:
            raise RuntimeError('Unknown pooler action: %s' % action)
        if res == 0:
            return True
        return False

    def _get_pooler_status(self) -> bool:
        result = self._cmd_manager.get_pooler_status()
        return bool(result)

    def request_rewind(self, primary_host: str) -> None:
        if not self.reset_wal_sources_stopped():
            return

        # pg_rewind can remove postmaster.opts before the next standby start.
        with contextlib.suppress(OSError, ValueError):
            self._local_postgres_command()

        if self.config.use_replication_slots:
            #
            # We should move pg_replslot directory somewhere before rewind
            # and move it back after it since pg_rewind doesn't do it.
            #
            try:
                helpers.backup_dir('%s/pg_replslot' % self.pgdata, '/tmp/pgconsul_replslots_backup')
            except Exception:
                logging.warning('Could not backup replication slots before rewinding. Skipping it.')

        logging.info('ACTION. Starting pg_rewind')
        self._cmd_manager.request_rewind(self.pgdata, primary_host)

    def poll_rewind(self, *, wait: bool = False) -> Literal['running', 'succeeded', 'failed'] | None:
        result = self._cmd_manager.poll_rewind(wait=wait)
        if result is None or isinstance(result, str):
            return result
        pgdata, status = result
        if status:
            return 'failed'

        if self.config.use_replication_slots and os.path.exists('/tmp/pgconsul_replslots_backup'):
            try:
                helpers.backup_dir('/tmp/pgconsul_replslots_backup', '%s/pg_replslot' % pgdata)
            except Exception:
                logging.warning('Could not restore replication slots after rewinding. Skipping it.')
        return 'succeeded'

    def _get_param_value(self, param):
        cursor = self._exec_query(f'SHOW {param}')
        (value,) = cursor.fetchone()
        return value

    def _alter_system_set_param(self, param: str, value=None, reset=False) -> bool:
        """Set or reset a PostgreSQL parameter via ALTER SYSTEM.

        Raises:
            PostgresConnectionError: if the DB connection is lost.
        """
        def equal() -> bool:
            return self._get_param_value(param) == value

        def unequal(prev_value) -> bool:
            return self._get_param_value(param) != prev_value

        if reset:
            prev_value = self._get_param_value(param)
            logging.info(f'ACTION. Resetting {param} with ALTER SYSTEM')
            query = SQL("ALTER SYSTEM RESET {param}").format(param=Identifier(param))
            self._exec_query(query)
            await_func: Callable[[], bool] = partial(unequal, prev_value)
            await_message = f'{param} is reset after reload'
        else:
            # A wrapped restore_command may include archive credentials.
            description = '<redacted>' if param == 'restore_command' else value
            logging.info(f'ACTION. Setting {param} to {description} with ALTER SYSTEM')
            query = SQL("ALTER SYSTEM SET {param} TO %(value)s").format(param=Identifier(param))
            self._exec_query(query, value=value)
            await_func = equal
            await_message = f'{param} is set to {description} after reload'

        reload_result = self._cmd_manager.reload_postgresql(self.pgdata)
        if reload_result:
            logging.debug(f'Reload has failed, not waiting for param {param} change')
            return False

        return helpers.await_for(await_func, self.config.postgres_timeout, await_message)

    def change_replication_type(self, synchronous_standby_names):
        return self._alter_system_set_param('synchronous_standby_names', synchronous_standby_names)

    def ensure_pooler_started(self):
        pooler_port_available, pooler_service_running = self.pgpooler('status')
        if pooler_service_running and not pooler_port_available:
            logging.warning('Service alive, but pooler not accepting connections, restarting.')
            stopped = self.pgpooler('stop')
            started = self.pgpooler('start')
            if stopped and started:
                logging.info('Pooler restarted successfully')
            else:
                logging.error('Pooler restart failed (stop=%s, start=%s)', stopped, started)
        elif not pooler_service_running:
            logging.info('Pooler not running, starting it')
            if self.pgpooler('start'):
                logging.info('Pooler started successfully')
            else:
                logging.error('Pooler start failed')

    def ensure_archive_mode(self):
        archive_mode = self._get_param_value('archive_mode')
        if archive_mode == 'off':
            return False
        return True

    def ensure_archiving_wal(self):
        archive_command = self._get_param_value('archive_command')
        if archive_command == self.DISABLED_ARCHIVE_COMMAND:
            logging.info('ACTION. Archive command was disabled, enabling it')
            self.resume_archiving_wal()
            logging.info('WAL archiving enabled successfully')
        if self._auto_conf_setting('archive_command') == self.DISABLED_ARCHIVE_COMMAND:
            logging.info('ACTION. Archive command was disabled in postgresql.auto.conf, resetting it')
            self.resume_archiving_wal()
            logging.info('WAL archiving enabled successfully (from auto.conf)')

    def stop_archiving_wal(self):
        return self._alter_system_set_param('archive_command', self.DISABLED_ARCHIVE_COMMAND)

    def resume_archiving_wal(self):
        return self._alter_system_set_param('archive_command', reset=True)

    def stop_archiving_wal_stopped(self):
        return self._edit_auto_conf_stopped({'archive_command': self.DISABLED_ARCHIVE_COMMAND})

    def stop_restoring_wal(self):
        # Keep recording WAL requests even while archive restore is disabled.
        disabled = self._get_param_value('restore_command') == self.DISABLED_RESTORE_COMMAND
        if not disabled:
            self.set_restore_monitor(False)
        self.set_restore_monitor(True)
        return disabled or self._alter_system_set_param('restore_command', self.DISABLED_RESTORE_COMMAND)

    def set_restore_monitor(self, enabled: bool) -> None:
        if not self.pgdata:
            return
        path = os.path.join(self.pgdata, self.RESTORE_STATUS_FILE)
        if os.path.isfile(path) == enabled:
            return
        if not enabled:
            with contextlib.suppress(FileNotFoundError):
                os.unlink(path)
            return
        # Repeated activation must preserve the last segment and its mtime.
        try:
            with open(path, 'x'):
                pass
        except FileExistsError:
            pass
        except OSError:
            logging.warning('Could not enable archive restore monitoring', exc_info=True)

    def archive_restore_status(self) -> tuple[str, int] | None:
        with contextlib.suppress(OSError):
            with open(os.path.join(self.pgdata, self.RESTORE_STATUS_FILE), 'rb') as marker:
                segment = marker.readline().strip()
                if re.fullmatch(rb'[0-9A-F]{24}', segment):
                    return segment.decode('ascii'), os.fstat(marker.fileno()).st_mtime_ns
        return None

    def _auto_conf_setting(self, name: str) -> str | None:
        path = os.path.join(self.pgdata, 'postgresql.auto.conf')
        with contextlib.suppress(FileNotFoundError):
            with open(path) as config:
                for line in config:
                    match = re.fullmatch(r"\s*" + name + r"\s*=\s*'(.*)'\s*", line)
                    if match:
                        return match[1].replace("''", "'").replace('\\\\', '\\')
        return None

    def _edit_auto_conf_stopped(self, settings: dict[str, str | None]) -> bool:
        if not self.pgdata or not os.path.isfile(os.path.join(self.pgdata, 'PG_VERSION')):
            logging.error('Cannot update postgresql.auto.conf without a PostgreSQL data directory')
            return False
        path = os.path.join(self.pgdata, 'postgresql.auto.conf')
        try:
            content: list[str] = []
            with contextlib.suppress(FileNotFoundError):
                with open(path) as config:
                    content = [line for line in config if line.partition('=')[0].strip() not in settings]
            with tempfile.NamedTemporaryFile(mode='w', dir=self.pgdata, delete=False) as config:
                temporary_path = config.name
                try:
                    config.writelines(content)
                    for name, value in settings.items():
                        if value is not None:
                            escaped = value.replace('\\', '\\\\').replace("'", "''")
                            config.write(f"{name} = '{escaped}'\n")
                    config.flush()
                    os.fsync(config.fileno())
                    os.replace(temporary_path, path)
                finally:
                    with contextlib.suppress(FileNotFoundError):
                        os.unlink(temporary_path)
        except OSError:
            logging.exception('Could not update postgresql.auto.conf on stopped PostgreSQL')
            return False
        return True

    def reset_wal_sources_stopped(self, *, disable_restore: bool = False) -> bool:
        restore = self.DISABLED_RESTORE_COMMAND if disable_restore else None
        if not self._edit_auto_conf_stopped({'primary_conninfo': None, 'primary_slot_name': None, 'restore_command': restore}):
            return False
        self.set_restore_monitor(False)
        return True

    def _local_postgres_command(self) -> list[str]:
        try:
            with open(os.path.join(self.pgdata, 'postmaster.opts')) as options:
                command = shlex.split(options.read())
        except FileNotFoundError:
            if self._postgres_options and self._postgres_options[0] == self.pgdata:
                return self._postgres_options[1]
            raise
        if not command:
            raise ValueError('Empty postmaster.opts')
        self._postgres_options = (self.pgdata, command)
        return command

    def prepare_startup_restore_monitor(self) -> None:
        try:
            command = subprocess.check_output(
                [*self._local_postgres_command(), '-C', 'restore_command'], cwd=self.pgdata,
                text=True, timeout=self.config.iteration_timeout,
            ).rstrip('\n')
        except (OSError, ValueError, subprocess.SubprocessError):
            logging.warning('Could not read restore_command before PostgreSQL startup')
            return
        if command and not command.startswith(self.RESTORE_PREFIX):
            self._edit_auto_conf_stopped({'restore_command': self.RESTORE_PREFIX + command})

    def resume_restoring_wal(self):
        # RESET can leave SHOW unchanged when the override matches postgresql.conf.
        self._exec_query('ALTER SYSTEM RESET restore_command')
        self.set_restore_monitor(False)
        return self.reload()

    def ensure_restoring_wal(self, *, monitor: bool = False) -> None:
        command = self._get_param_value('restore_command')
        # Only pgconsul overrides restore_command in postgresql.auto.conf.
        override = self._auto_conf_setting('restore_command')
        if self.DISABLED_RESTORE_COMMAND in (command, override) or (override is not None and not override.startswith(self.RESTORE_PREFIX)):
            self.resume_restoring_wal()
            return
        self.set_restore_monitor(bool(command) and monitor)
        if not command or command.startswith(self.RESTORE_PREFIX) == monitor:
            return
        if monitor:
            self._exec_query('ALTER SYSTEM SET restore_command TO %(command)s', command=self.RESTORE_PREFIX + command)
            self.reload()
        else:
            self.resume_restoring_wal()

    def checkpoint(self, query=None):
        """Perform checkpoint.

        Raises:
            PostgresConnectionError: if the DB connection is lost (propagates
                from _exec_without_result to the caller).
        """
        logging.info('ACTION. Initiating checkpoint')
        if not query:
            query = 'CHECKPOINT'
        return self._exec_without_result(query)

    def write_wal_barrier(self):
        """Flush preceding WAL on a synchronous standby."""
        cur = self._create_cursor()
        try:
            cur.execute('BEGIN')
            cur.execute('SET LOCAL synchronous_commit = on')
            cur.execute('CREATE TABLE IF NOT EXISTS public.pgconsul_wal_barrier (id integer)')
            cur.execute('TRUNCATE public.pgconsul_wal_barrier')
            cur.execute('INSERT INTO public.pgconsul_wal_barrier (id) VALUES (1)')
            cur.execute('COMMIT')
        except psycopg2.OperationalError as exc:
            self.close()
            raise PostgresConnectionError(str(exc)) from exc
        finally:
            cur.close()

    def start_postgresql(self, timeout=60):
        """
        Start PG server on current host
        """
        return self._cmd_manager.start_postgresql(timeout, self.pgdata)

    def request_postgresql_start(self, timeout: float = 60) -> bool:
        try:
            self._cmd_manager.request_postgresql_start(timeout, self.pgdata)
        except OSError:
            logging.exception('Could not launch the PostgreSQL start command')
            return False
        return True

    def postgresql_start_pending(self) -> bool:
        return self._cmd_manager.postgresql_start_pending()

    def request_postgresql_stop(self, timeout: float = 60) -> bool:
        try:
            self._cmd_manager.request_postgresql_stop(timeout, self.pgdata)
        except OSError:
            logging.exception('Could not launch the PostgreSQL stop command')
            return False
        return True

    def poll_postgresql_stop(self) -> int | Literal['running'] | None:
        return self._cmd_manager.poll_postgresql_stop()

    def maintenance_pending(self) -> bool:
        """Wait for PostgreSQL start and stop. HostRecovery handles pg_rewind separately."""
        if self.postgresql_start_pending():
            logging.info('Waiting for PostgreSQL start before confirming maintenance')
            return True
        # Switchover and resetup still need the stop result when normal iterations resume.
        stop = self._cmd_manager.poll_postgresql_stop(consume=False)
        # pg_ctl stop -W can exit before the postmaster has stopped.
        if stop == 'running' or (stop == 0 and self.is_postgresql_running()):
            logging.info('Waiting for PostgreSQL stop before confirming maintenance')
            return True
        return False

    def startup_wal_segment(self) -> str | None:
        try:
            with open(os.path.join(self.pgdata, 'postmaster.pid')) as fobj:
                postmaster_pid = int(fobj.readline())
            processes = subprocess.check_output(['ps', '-axww', '-o', 'ppid=,command='], text=True, timeout=self.config.iteration_timeout)
        except (OSError, ValueError, subprocess.SubprocessError):
            return None
        for line in processes.splitlines():
            fields = line.split(None, 1)
            if len(fields) == 2 and fields[0] == str(postmaster_pid):
                match = re.search(r'\bstartup recovering ([A-F0-9]{24})\b', fields[1])
                if match:
                    return match[1]
        return None

    def replay_lsn(self) -> int | None:
        with contextlib.closing(self._exec_query('SELECT pg_last_wal_replay_lsn()')) as cursor:
            lsn = cursor.fetchone()[0]
        return lsn_value(lsn) if lsn is not None else None

    def get_postgresql_status(self):
        """
        Returns PG status on current host
        """
        return self._cmd_manager.get_postgresql_status(self.pgdata)

    def is_postgresql_running(self) -> bool:
        """Return whether the service manager reports PostgreSQL as running."""
        return self.get_postgresql_status() == 0

    def stop_postgresql(self, timeout=60, wait=True):
        """
        Stop PG server on current host

        If synchronous replication is ON, but sync replica is dead, then we aren't able to stop PG.
        """
        return self._cmd_manager.stop_postgresql(timeout, self.pgdata, wait=wait)

    def is_replaying_wal(self, check_time):
        prev_replay_diff = self.get_replay_diff()
        time.sleep(check_time)
        replay_diff = self.get_replay_diff()
        return prev_replay_diff < replay_diff

    def pg_wal_replay_resume(self):
        if self.is_wal_replay_paused():
            logging.debug('WAL replay is paused. So we resume it')
            self._pg_wal_replay("resume")

    def is_wal_replay_paused(self):
        # Recovery control functions must not be evaluated on a primary.
        return self._exec_query(
            'SELECT CASE WHEN pg_is_in_recovery() THEN pg_is_wal_replay_paused() ELSE false END;'
        ).fetchone()[0]

    def _is_wal_receiver_stopped(self) -> bool:
        """
        True if pg_stat_wal_receiver has no rows (receiver process is gone).
        Raises on query errors so callers do not treat DB failures as "stopped".
        """
        cur = self._exec_query('SELECT pid FROM pg_stat_wal_receiver')
        return not cur.fetchall()

    def disable_wal_receiver(self, timeout: float) -> bool:
        """
        Disable walreceiver by clearing primary_conninfo, reloading, and waiting
        until the receiver process actually disappears.

        Startup applies the reload asynchronously, so emptying primary_conninfo
        alone does not guarantee that WAL is no longer being received/acked.
        """
        try:
            if self._exec_query('SHOW primary_conninfo;').fetchone()[0] != '':
                logging.info('ACTION. Disabling walreceiver.')
                self._alter_system_set_param('primary_conninfo', '')
                if not self.reload():
                    logging.error('Could not reload PostgreSQL after disabling walreceiver.')
                    return False
            else:
                logging.debug('primary_conninfo is already empty')

            if not helpers.await_for(
                self._is_wal_receiver_stopped,
                timeout,
                'walreceiver to stop',
            ):
                logging.error('Walreceiver did not stop within %.1fs after disable.', timeout)
                return False
            logging.info('Walreceiver stopped.')
            return True
        except Exception as exc:
            logging.error('Could not disable walreceiver. Unexpected error.')
            logging.exception(exc)
            return False

    def _wal_receiver_timeout(self) -> int:
        cursor = self._exec_query("SELECT setting::int/1000 from pg_settings where name = 'wal_receiver_timeout';")
        return int(cursor.fetchone()[0])

    def _pg_wal_replay(self, pause_or_resume):
        logging.info('ACTION. WAL replay: %s', pause_or_resume)
        self._exec_query(f'SELECT pg_wal_replay_{pause_or_resume}();')

    def check_extension_installed(self, name):
        cur = self._exec_query(f"SELECT * FROM pg_extension WHERE extname = '{name}';")
        result = cur.fetchall()
        return len(result) == 1

    def is_host_unreachable(self, primary: str | None = None, check_primary: bool = True) -> bool:
        """
        Check if a host is NOT accessible via the postgres protocol.

        Returns True if the host is unreachable (dead), False if it is reachable.
        When *primary* is not provided, the primary FQDN is resolved via
        ``get_primary_fqdn()``; if that returns an empty value, False is
        returned (no primary to check — treat as reachable).
        """
        if not primary:
            primary = self.get_primary_fqdn()
            if not primary:
                return False
        append = self.config.append_primary_conn_string
        if check_primary and ('target_session_attrs' not in append):
            ensure_connect_primary = 'target_session_attrs=primary'
        else:
            ensure_connect_primary = ''

        conn = None
        try:
            deadline = time.monotonic() + self.config.iteration_timeout
            conn = psycopg2.connect(
                'host=%s %s %s' % (primary, append, ensure_connect_primary),
                async_=True,
            )
            wait_async_operation(conn, deadline)
            cur = conn.cursor()
            cur.execute('SELECT 42')
            wait_async_operation(conn, deadline)
            result = cur.fetchone()
            if result and result[0] == 42:
                return False
            return True
        except Exception as err:
            logging.debug('%s while trying to check primary health.', str(err))
            return True
        finally:
            if conn is not None:
                conn.close()

    def reload(self):
        return not bool(self._cmd_manager.reload_postgresql(self.pgdata))


def build_postgres_config(config: RawConfigParser) -> PostgresConfig:
    """Build PostgresConfig from the 'global' section of an INI config."""
    return PostgresConfig(
        conn_string=config.get('global', 'local_conn_string'),
        use_lwaldump=config.getboolean('global', 'use_lwaldump') or config.getboolean('global', 'quorum_commit'),
        working_dir=config.get('global', 'working_dir'),
        recovery_filepath=config.get('global', 'recovery_conf_rel_path'),
        use_replication_slots=config.getboolean('global', 'use_replication_slots'),
        standalone_pooler=config.getboolean('global', 'standalone_pooler'),
        pooler_addr=config.get('global', 'pooler_addr'),
        pooler_port=config.getint('global', 'pooler_port'),
        pooler_conn_timeout=config.getfloat('global', 'pooler_conn_timeout'),
        postgres_timeout=config.getfloat('global', 'postgres_timeout'),
        iteration_timeout=config.getfloat('global', 'iteration_timeout'),
        append_primary_conn_string=config.get('global', 'append_primary_conn_string', fallback=''),
        wals_to_upload=config.getint('global', 'wals_to_upload'),
    )


def create_postgres(config: RawConfigParser, cmd_manager: CommandManager) -> Postgres:
    """Factory: build a Postgres instance from config and a CommandManager."""
    return Postgres(config=build_postgres_config(config), cmd_manager=cmd_manager)
