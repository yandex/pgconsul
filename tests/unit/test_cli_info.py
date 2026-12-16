import json
from configparser import ConfigParser
from contextlib import nullcontext
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from src.types import MaintenanceState, ReplicaInfo, SsnInfo, ZkState

with patch('src.read_config', create=True), patch('src.init_logging', create=True):
    from src.cli import show_info


@pytest.fixture
def read_info(tmp_path, capsys, zk):
    conf = ConfigParser()
    conf['global'] = {'working_dir': str(tmp_path)}

    def read(state, db_state, *, short=False):
        (tmp_path / '.pgconsul_db_state.cache').write_text(json.dumps(db_state))
        with patch('src.cli.create_zk', return_value=nullcontext(zk)), patch.object(zk, 'get_state', return_value=state):
            show_info(SimpleNamespace(short=short, json=True), conf)
        return json.loads(capsys.readouterr().out)

    return read


def test_info_formats_timestamps_and_shows_local_timeline(read_info):
    state = ZkState(
        timeline=3,
        last_failover_time=0.0,
        last_switchover_time=1.5,
        maintenance=MaintenanceState(status='enable', ts='2.25'),
        replics_info=[ReplicaInfo(client_hostname='replica', backend_start_ts=3, reply_time_ms=4010)],
        synchronous_standby_names={'primary': SsnInfo(value='replica', last_update='6.125')},
    )
    db_state = {'timeline': 4, 'wal_receiver': {'last_msg_receipt_time_msec': 5020}}
    info = read_info(state, db_state)

    assert info['last_failover_time'] == [{'ts': 0.0}, {'time': '1970-01-01T00:00:00+00:00'}]
    assert info['last_switchover_time'] == [{'ts': 1.5}, {'time': '1970-01-01T00:00:01.500000+00:00'}]
    assert info['maintenance']['since'] == [{'ts': '2.25'}, {'time': '1970-01-01T00:00:02.250000+00:00'}]
    replica = info['replics_info'][0]
    assert replica['backend_start'] == [{'ts': 3}, {'time': '1970-01-01T00:00:03+00:00'}]
    assert type(replica['backend_start'][0]['ts']) is int
    assert replica['reply_time'] == [{'ts': 4010}, {'time': '1970-01-01T00:00:04.010000+00:00'}]
    assert type(replica['reply_time'][0]['ts']) is int
    receipt = info['wal_receiver']['last_msg_receipt_time']
    assert receipt == [{'ts': 5020}, {'time': '1970-01-01T00:00:05.020000+00:00'}]
    assert type(receipt[0]['ts']) is int
    assert info['synchronous_standby_names']['primary']['last_update'] == [{'ts': '6.125'}, {'time': '1970-01-01T00:00:06.125000+00:00'}]
    assert info['timeline'] == {'zk': 3, 'db': 4}
    assert 'timeline_local' not in info

    short = read_info(state, db_state, short=True)
    assert short['last_failover_time'] == 0.0
    assert short['maintenance'] == {'status': 'enable', 'ts': '2.25'}
    assert 'timeline' not in short


def test_info_null_timestamps_and_missing_local_timeline(read_info):
    state = ZkState(
        timeline=3,
        maintenance=MaintenanceState(status='enable', ts=None),
        replics_info=[ReplicaInfo(backend_start_ts=None, reply_time_ms=None)],
        synchronous_standby_names={
            'missing': SsnInfo(value='replica', last_update=None),
            'empty': SsnInfo(value='replica', last_update=''),
            'invalid': SsnInfo(value='replica', last_update='invalid'),
        },
    )
    info = read_info(state, {'wal_receiver': {'last_msg_receipt_time_msec': None}})

    assert info['last_failover_time'] is None
    assert info['last_switchover_time'] is None
    assert info['maintenance']['since'] is None
    assert info['replics_info'][0]['backend_start'] is None
    assert info['replics_info'][0]['reply_time'] is None
    assert info['wal_receiver']['last_msg_receipt_time'] is None
    for host in ('missing', 'empty', 'invalid'):
        assert info['synchronous_standby_names'][host]['last_update'] is None
    assert info['timeline'] == {'zk': 3, 'db': None}


def test_info_zero_wal_receipt_time_keeps_raw_value(read_info):
    info = read_info(ZkState(), {'wal_receiver': {'last_msg_receipt_time_msec': 0}})
    assert info['wal_receiver']['last_msg_receipt_time'] == [{'ts': 0}, {'time': None}]
