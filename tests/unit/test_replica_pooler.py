import logging
from configparser import RawConfigParser
from unittest.mock import Mock, call

import pytest

from src.main import pgconsul
from src.pg import Postgres


@pytest.mark.parametrize('results, error', [
    ([(False, True), False, True], 'Pooler restart failed'),
    ([(False, True), True, False], 'Pooler restart failed'),
    ([(False, False), False], 'Pooler start failed'),
])
def test_pooler_command_failure_is_logged(results, error, caplog):
    db = Postgres.__new__(Postgres)
    db.pgpooler = Mock(side_effect=results)
    with caplog.at_level(logging.INFO):
        db.ensure_pooler_started()

    assert any(record.levelno == logging.ERROR and error in record.getMessage() for record in caplog.records)
    assert 'successfully' not in caplog.text


@pytest.mark.parametrize('enabled, port_available, service_running, actions', [
    (True, True, True, ['status']),
    (True, False, True, ['status', 'stop', 'start']),
    (True, False, False, ['status', 'start']),
    (False, False, True, []),
    (False, False, False, []),
])
def test_pooler_on_primary_allowed_to_stay_open_without_leader_lock(
    enabled, port_available, service_running, actions,
):
    consul = pgconsul.__new__(pgconsul)
    consul.config = RawConfigParser()
    consul.config.read_dict({'replica': {'start_pooler': enabled}})
    consul.zk = Mock()
    consul.zk.get_current_lock_holder.return_value = None
    consul._replication_manager = Mock()
    consul._replication_manager.should_close.return_value = False
    consul.db = Postgres.__new__(Postgres)
    consul.db.pgpooler = Mock(side_effect=[(port_available, service_running), True, True])

    consul.resolve_zk_primary_lock('primary')

    assert consul.db.pgpooler.call_args_list == [call(action) for action in actions]
    consul.zk.reconnect.assert_called_once_with()
