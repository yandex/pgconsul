# encoding: utf-8
"""
Unit tests for switchover and failover methods in src/main.py.

Tests cover:
  - _candidate_is_sync_with_primary: replay lag logic
  - _accept_failover: PostgresConnectionError returns None; unexpected errors propagate
"""

import pytest
from unittest.mock import MagicMock, patch, PropertyMock


from src.types import DbState, ReplicaInfo, ZkState


def _make_pgconsul():
    """
    Create a pgconsul instance bypassing __init__ entirely.

    We patch __init__ to do nothing, then inject the minimal attributes
    needed by the methods under test.
    """
    from src.main import PgconsulConfig
    with patch('src.main.pgconsul.__init__', return_value=None):
        from src.main import Pgconsul
        inst = Pgconsul.__new__(Pgconsul)

    # Minimal mocks required by the methods under test
    inst.db = MagicMock()
    inst.config = PgconsulConfig(
        welcome_message='',
        working_dir='/tmp',
        iteration_timeout=0.0,
        quorum_commit=False,
        use_lwaldump=False,
        update_prio_in_zk=False,
        use_replication_slots=False,
        replication_slots_polling=False,
        priority='100',
        stream_from=None,
        autofailover=False,
        switchover_replica_turn_timeout=0.0,
        switchover_rollback_timeout=0.0,
        max_rewind_retries=0,
        election_timeout=0,
        max_allowed_switchover_lag_ms=0,
        allow_potential_data_loss=False,
        close_detached_after=0.0,
        start_pooler=False,
        recovery_timeout=0.0,
        primary_switch_disable_archive_restore=False,
        primary_unavailability_timeout=0.0,
        walreceiver_disable_timeout=0.0,
        min_failover_timeout=0.0,
        change_replication_type=False,
        sync_replication_in_maintenance=False,
        promote_checkpoint_sql=None,
        failure_name=None,
        failure_count=100000000,
        sleep_before_disable_walreceiver=0.0,
        election_lsn_read_sleep=0.0,
        election_loser_timeout=0,
    )
    inst._timings = MagicMock()

    return inst


# ---------------------------------------------------------------------------
# Tests: _candidate_is_sync_with_primary
# ---------------------------------------------------------------------------

class TestCandidateIsSyncWithPrimary:
    """_candidate_is_sync_with_primary checks replay lag for the candidate."""

    def _make(self):
        inst = _make_pgconsul()
        return inst

    def _replica_info(self, app_name='replica1', replay_lag_msec=0):
        return ReplicaInfo.from_dict({
            'application_name': app_name,
            'state': 'streaming',
            'replay_lag_msec': replay_lag_msec,
        })

    def test_returns_true_when_lag_within_limit(self):
        """Returns True when replay lag is within the allowed limit."""
        inst = self._make()
        inst.config.max_allowed_switchover_lag_ms = 100

        with patch('src.helpers.app_name_from_fqdn', return_value='replica1'):
            result = inst._candidate_is_sync_with_primary(
                [self._replica_info('replica1', replay_lag_msec=50)],
                'replica1.example.com',
            )
        assert result is True

    def test_returns_false_when_lag_exceeds_limit(self):
        """Returns False when lag exceeds limit and data loss not allowed."""
        inst = self._make()
        inst.config.max_allowed_switchover_lag_ms = 100

        with patch('src.helpers.app_name_from_fqdn', return_value='replica1'):
            result = inst._candidate_is_sync_with_primary(
                [self._replica_info('replica1', replay_lag_msec=200)],
                'replica1.example.com',
            )
        assert result is False

    def test_returns_true_when_lag_exceeds_but_data_loss_allowed(self):
        """Returns True when lag is high but allow_potential_data_loss=True."""
        inst = self._make()
        inst.config.max_allowed_switchover_lag_ms = 100
        inst.config.allow_potential_data_loss = True

        with patch('src.helpers.app_name_from_fqdn', return_value='replica1'):
            result = inst._candidate_is_sync_with_primary(
                [self._replica_info('replica1', replay_lag_msec=999)],
                'replica1.example.com',
            )
        assert result is True

    def test_returns_false_when_candidate_not_in_replics_info(self):
        """Returns False when candidate is not in replics_info."""
        inst = self._make()
        inst.config.max_allowed_switchover_lag_ms = 100

        with patch('src.helpers.app_name_from_fqdn', return_value='replica1'):
            result = inst._candidate_is_sync_with_primary(
                [],  # empty list — no replicas
                'replica1.example.com',
            )
        assert result is False

    def test_returns_false_when_replay_lag_is_none(self):
        """Returns False when replay_lag_msec is missing."""
        inst = self._make()
        inst.config.max_allowed_switchover_lag_ms = 100

        info = ReplicaInfo.from_dict({'application_name': 'replica1', 'state': 'streaming', 'replay_lag_msec': None})
        with patch('src.helpers.app_name_from_fqdn', return_value='replica1'):
            result = inst._candidate_is_sync_with_primary([info], 'replica1.example.com')
        assert result is False


# ---------------------------------------------------------------------------
# Tests: _all_side_replicas_turned_to_the_candidate
# ---------------------------------------------------------------------------

class TestAllSideReplicasTurnedToTheCandidate:
    """_all_side_replicas_turned_to_the_candidate returns False on DB error."""

    def _make(self):
        from src.main import Pgconsul
        with patch('src.main.pgconsul.__init__', return_value=None):
            inst = Pgconsul.__new__(Pgconsul)
        inst.db = MagicMock()
        return inst

    def test_returns_true_when_all_replicas_turned(self):
        """Returns True when all side replicas are streaming from the candidate."""
        inst = self._make()
        inst.db.get_replics_info.return_value = [
            ReplicaInfo.from_dict({'application_name': 'replica2', 'state': 'streaming'}),
        ]
        with patch('src.helpers.app_name_from_fqdn', side_effect=lambda x: x.split('.')[0]):
            result = inst._all_side_replicas_turned_to_the_candidate(['replica2.example.com'])
        assert result is True

    def test_returns_false_on_connection_error(self):
        """PostgresConnectionError → return False (await_for will retry)."""
        from src.exceptions import PostgresConnectionError
        inst = self._make()
        inst.db.get_replics_info.side_effect = PostgresConnectionError("db down")
        with patch('src.helpers.app_name_from_fqdn', side_effect=lambda x: x.split('.')[0]):
            result = inst._all_side_replicas_turned_to_the_candidate(['replica2.example.com'])
        assert result is False


# ---------------------------------------------------------------------------
# Tests: _accept_failover — PostgresConnectionError must not kill the process
# ---------------------------------------------------------------------------

class TestAcceptFailoverConnectionError:
    """_accept_failover must not call sys.exit on PostgresConnectionError."""

    def _make(self):
        inst = _make_pgconsul()
        inst.zk = MagicMock()
        inst._master_lost_ts = 0.0
        return inst

    def test_returns_none_on_postgres_connection_error(self):
        """PostgresConnectionError during failover checks → return None, no sys.exit."""
        from src.exceptions import PostgresConnectionError
        inst = self._make()
        inst._can_do_failover = MagicMock(side_effect=PostgresConnectionError("db down"))

        with patch('sys.exit') as mock_exit:
            result = inst._accept_failover(switchover_in_progress=False)

        assert result is None
        mock_exit.assert_not_called()

    def test_propagates_unexpected_exception(self):
        """Unexpected Exception (not PostgresConnectionError) → propagates to run_iteration()."""
        inst = self._make()
        inst._can_do_failover = MagicMock(side_effect=RuntimeError("unexpected"))

        with patch('sys.exit') as mock_exit:
            with pytest.raises(RuntimeError):
                inst._accept_failover(switchover_in_progress=False)

        mock_exit.assert_not_called()


class TestGetStreamingReplicas:

    def _make(self):
        from src.main import Pgconsul
        with patch('src.main.pgconsul.__init__', return_value=None):
            inst = Pgconsul.__new__(Pgconsul)
        inst.db = MagicMock()
        inst.zk = MagicMock()
        return inst

    def test_raises_on_connection_error(self):
        from src.exceptions import PostgresConnectionError
        inst = self._make()
        inst.db.get_replics_info.side_effect = PostgresConnectionError("db down")
        with pytest.raises(PostgresConnectionError):
            inst._get_streaming_replicas()

    def test_returns_streaming_hosts(self):
        inst = self._make()
        inst.db.get_replics_info.return_value = [ReplicaInfo.from_dict({'application_name': 'host1'})]
        inst.zk.get_members.return_value = ['host1.example.com', 'host2.example.com']
        with patch('src.helpers.app_name_from_fqdn', side_effect=lambda x: x.split('.')[0]):
            result = inst._get_streaming_replicas()
        assert result == ['host1.example.com']


class TestMakeElection:

    def _make(self):
        inst = _make_pgconsul()
        inst.zk = MagicMock()
        inst.config.election_timeout = 10
        inst._replication_manager = MagicMock()
        return inst

    def test_returns_false_without_sys_exit_on_election_error(self):
        from src.failover_election import ElectionError
        inst = self._make()
        inst.db.get_wal_receive_lsn.return_value = 0
        inst.zk.get_alive_hosts.return_value = []
        with patch('src.main.helpers.make_current_replics_quorum', return_value=[]), \
             patch('src.main.FailoverElection') as MockElection:
            MockElection.return_value.make_election.side_effect = ElectionError("election failed")
            with patch('sys.exit') as mock_exit:
                result = inst._make_election(replica_infos=[], allow_data_loss=False)
        assert result is False
        mock_exit.assert_not_called()


class TestDoPrimarySwitchoverCosmetic:
    """_do_primary_switchover continues when cosmetic operations raise PostgresConnectionError."""

    def _make(self):
        inst = _make_pgconsul()
        inst.zk = MagicMock()
        inst._replication_manager = MagicMock()
        return inst

    def test_switchover_continues_when_checkpoint_raises(self):
        """checkpoint() raises PostgresConnectionError → switchover continues, pgpooler('stop') is called."""
        from src.exceptions import PostgresConnectionError
        inst = self._make()

        inst._replication_manager.change_replication_to_sync_host.return_value = True
        inst.zk.write_switchover_candidate.return_value = True
        inst.zk.write_switchover_side_replicas.return_value = True
        inst.zk.get_switchover_state.return_value = 'candidate_found'
        inst.db.get_replics_info.side_effect = PostgresConnectionError("db down")
        inst.db.checkpoint.side_effect = PostgresConnectionError("db down")
        inst._debug_failure = MagicMock(return_value=True)

        db_state = DbState.from_dict({'replics_info': []})
        zk_state = ZkState()

        with patch('src.main.log_event'), \
             patch('src.main.helpers.await_for', return_value=True), \
             patch.object(inst, '_get_streaming_replicas', return_value=[]), \
             patch.object(inst, '_store_replics_info'):
            inst._do_primary_switchover('replica1.example.com', db_state, zk_state)

        inst.db.pgpooler.assert_called_with('stop')

    def test_switchover_continues_when_replics_info_update_raises(self):
        """get_replics_info raises in cosmetic block → switchover continues, checkpoint is still attempted."""
        from src.exceptions import PostgresConnectionError
        inst = self._make()

        inst._replication_manager.change_replication_to_sync_host.return_value = True
        inst.zk.write_switchover_candidate.return_value = True
        inst.zk.write_switchover_side_replicas.return_value = True
        inst.zk.get_switchover_state.return_value = 'candidate_found'
        inst.db.get_replics_info.side_effect = PostgresConnectionError("db down")
        inst.db.checkpoint.return_value = True
        inst._debug_failure = MagicMock(return_value=True)

        db_state = DbState.from_dict({'replics_info': []})
        zk_state = ZkState()

        with patch('src.main.log_event'), \
             patch('src.main.helpers.await_for', return_value=True), \
             patch.object(inst, '_get_streaming_replicas', return_value=[]), \
             patch.object(inst, '_store_replics_info'):
            inst._do_primary_switchover('replica1.example.com', db_state, zk_state)

        inst.db.checkpoint.assert_called_once()
        inst.db.pgpooler.assert_called_with('stop')
