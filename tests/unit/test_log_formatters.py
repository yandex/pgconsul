"""
Unit tests for src/log_formatters.py
"""


import logging
import unittest

from src.types import DbState, MaintenanceState, ReplicaInfo, SsnInfo, SwitchoverPrimaryInfo, ZkState
from src.log_formatters import (
    format_db_state_for_log,
    format_zk_state_for_log,
    format_replics_info_for_log,
    log_separator,
    log_event,
)


class TestFormatDbStateForLog(unittest.TestCase):
    def test_empty_state(self):
        expected = 'DB State:\n  Role: NONE\n  Timeline: None\n  PostgreSQL: stopped\n  Bouncer: stopped\n  Replicas: none'
        self.assertEqual(format_db_state_for_log(DbState.from_dict({})), expected)
        self.assertEqual(format_db_state_for_log(DbState()), expected)

    def test_none(self):
        result = format_db_state_for_log(None)
        self.assertEqual(result, 'DB State: (empty)')

    def test_basic_primary(self):
        db_state = DbState.from_dict({
            'role': 'primary',
            'timeline': 5,
            'running': True,
            'opened': True,
        })
        result = format_db_state_for_log(db_state)
        self.assertIn('DB State:', result)
        self.assertIn('Role: PRIMARY', result)
        self.assertIn('Timeline: 5', result)
        self.assertIn('PostgreSQL: running', result)
        self.assertIn('Bouncer: running', result)
        self.assertIn('Replicas: none', result)

    def test_stopped_postgres(self):
        db_state = DbState.from_dict({
            'role': 'replica',
            'running': False,
            'opened': False,
        })
        result = format_db_state_for_log(db_state)
        self.assertIn('Role: REPLICA', result)
        self.assertIn('PostgreSQL: stopped', result)
        self.assertIn('Bouncer: stopped', result)

    def test_with_replicas(self):
        db_state = DbState.from_dict({
            'role': 'primary',
            'running': True,
            'opened': True,
            'replics_info': [
                {
                    'client_hostname': 'replica1.example.com',
                    'state': 'streaming',
                    'sync_state': 'sync',
                    'replay_lag_msec': 10,
                },
                {
                    'client_hostname': 'replica2.example.com',
                    'state': 'streaming',
                    'sync_state': 'async',
                    'replay_lag_msec': 250,
                },
            ],
        })
        result = format_db_state_for_log(db_state)
        self.assertIn('Replicas (2):', result)
        self.assertIn('replica1.example.com', result)
        self.assertIn('state=streaming', result)
        self.assertIn('sync=sync', result)
        self.assertIn('lag=10ms', result)
        self.assertIn('replica2.example.com', result)
        self.assertIn('sync=async', result)
        self.assertIn('lag=250ms', result)

    def test_unknown_role(self):
        db_state = DbState.from_dict({'running': True})
        result = format_db_state_for_log(db_state)
        self.assertIn('Role: NONE', result)


class TestFormatZkStateForLog(unittest.TestCase):
    def test_default_state(self):
        self.assertEqual(format_zk_state_for_log(ZkState()), 'ZK State:\n  Timeline: None\n  Desired primary: NONE')

    def test_none(self):
        result = format_zk_state_for_log(None)
        self.assertEqual(result, 'ZK State: (empty)')

    def test_basic_state(self):
        """Test basic state returned by Zookeeper.get_state()"""
        zk_state = ZkState(
            timeline=3,
            desired_primary='primary.example.com',
        )
        result = format_zk_state_for_log(zk_state)
        self.assertIn('ZK State:', result)
        self.assertIn('Timeline: 3', result)
        self.assertIn('Desired primary: primary.example.com', result)
        # These fields don't exist in get_state()
        self.assertNotIn('Quorum locks', result)
        self.assertNotIn('Alive locks', result)

    def test_no_leader(self):
        """Test with no desired primary"""
        zk_state = ZkState(
            timeline=1,
            desired_primary=None,
        )
        result = format_zk_state_for_log(zk_state)
        self.assertIn('Desired primary: NONE', result)

    def test_switchover_state(self):
        """Test switchover state fields"""
        zk_state = ZkState(
            timeline=2,
            desired_primary='primary.example.com',
            switchover_state='initiated',
            switchover_candidate='replica1.example.com',
            switchover_side_replicas=['replica2.example.com', 'replica3.example.com'],
            switchover=SwitchoverPrimaryInfo.from_dict({
                'hostname': 'primary.example.com',
                'timeline': 2,
            }),
        )
        result = format_zk_state_for_log(zk_state)
        self.assertIn('Switchover state: initiated', result)
        self.assertIn('Switchover candidate: replica1.example.com', result)
        self.assertIn('Switchover side replicas (2):', result)
        self.assertIn('Switchover primary (old): primary.example.com', result)
        self.assertIn('Switchover primary timeline: 2', result)

    def test_failover_state(self):
        """Test failover state with real keys"""
        zk_state = ZkState(
            timeline=4,
            desired_primary=None,
            failover_state='promoting',
            current_promoting_host='replica1.example.com',
        )
        result = format_zk_state_for_log(zk_state)
        self.assertIn('Failover state: promoting', result)
        self.assertIn('Promoting host: replica1.example.com', result)

    def test_maintenance(self):
        """Test maintenance status and timestamp"""
        zk_state = ZkState(
            timeline=1,
            desired_primary='primary.example.com',
            maintenance=MaintenanceState(
                status='primary.example.com',
                ts=1234567890.0,
            ),
        )
        result = format_zk_state_for_log(zk_state)
        self.assertIn('Maintenance: primary.example.com', result)
        self.assertIn('Maintenance timestamp: 1234567890.0', result)

    def test_maintenance_none_status(self):
        """Test maintenance with None status (should not be displayed)"""
        zk_state = ZkState(
            timeline=1,
            desired_primary='primary.example.com',
            maintenance=MaintenanceState(
                status=None,
                ts=1234567890.0,
            ),
        )
        result = format_zk_state_for_log(zk_state)
        self.assertNotIn('Maintenance:', result)

    def test_no_switchover_no_failover(self):
        """Test minimal state without switchover/failover"""
        zk_state = ZkState(
            timeline=1,
            desired_primary='primary.example.com',
        )
        result = format_zk_state_for_log(zk_state)
        self.assertNotIn('Switchover', result)
        self.assertNotIn('Failover', result)

    def test_last_failover_time(self):
        """Test last failover time"""
        zk_state = ZkState(
            timeline=5,
            desired_primary='primary.example.com',
            last_failover_time=1234567890.0,
        )
        result = format_zk_state_for_log(zk_state)
        self.assertIn('Last failover time: 1234567890.0', result)

    def test_last_switchover_time(self):
        """Test last switchover time"""
        zk_state = ZkState(
            timeline=5,
            desired_primary='primary.example.com',
            last_switchover_time=1234567890.0,
        )
        result = format_zk_state_for_log(zk_state)
        self.assertIn('Last switchover time: 1234567890.0', result)

    def test_single_node(self):
        """Test single node mode"""
        zk_state = ZkState(
            timeline=1,
            desired_primary='primary.example.com',
            single_node=True,
        )
        result = format_zk_state_for_log(zk_state)
        self.assertIn('Single node: True', result)

    def test_last_leader(self):
        """Test last leader (real key is 'last_leader', not 'last_primary')"""
        zk_state = ZkState(
            timeline=3,
            desired_primary='new-primary.example.com',
            last_leader='old-primary.example.com',
        )
        result = format_zk_state_for_log(zk_state)
        self.assertIn('Last primary: old-primary.example.com', result)

    def test_synchronous_standby_names(self):
        """Test synchronous standby values and update times"""
        zk_state = ZkState(
            timeline=5,
            desired_primary='primary.example.com',
            synchronous_standby_names={
                'replica1.example.com': SsnInfo(value='replica1.example.com', last_update='1234567890.0'),
                'replica2.example.com': SsnInfo(value='replica2.example.com', last_update='1234567891.0'),
            },
        )
        result = format_zk_state_for_log(zk_state)
        self.assertIn('Synchronous standby names:', result)
        self.assertIn('replica1.example.com: replica1.example.com', result)
        self.assertIn('replica2.example.com: replica2.example.com', result)
        self.assertIn('(updated: 1234567890.0)', result)

    def test_comprehensive_state(self):
        """Test comprehensive state with all fields"""
        zk_state = ZkState(
            timeline=5,
            desired_primary='primary.example.com',
            maintenance=MaintenanceState(
                status=None,
                ts=None,
            ),
            switchover_state=None,
            switchover_candidate=None,
            switchover_side_replicas=None,
            switchover=None,
            failover_state=None,
            current_promoting_host=None,
            last_failover_time=1234567890.0,
            last_switchover_time=1234567891.0,
            single_node=False,
            last_leader='old-primary.example.com',
            synchronous_standby_names={
                'replica1.example.com': SsnInfo(value='replica1.example.com', last_update='1234567890.0'),
            },
        )
        result = format_zk_state_for_log(zk_state)
        self.assertIn('ZK State:', result)
        self.assertIn('Timeline: 5', result)
        self.assertIn('Desired primary: primary.example.com', result)
        self.assertIn('Last failover time: 1234567890.0', result)
        self.assertIn('Last switchover time: 1234567891.0', result)
        # single_node: False is not displayed (only shown when True)
        self.assertNotIn('Single node:', result)
        self.assertIn('Last primary: old-primary.example.com', result)
        self.assertIn('Synchronous standby names:', result)


class TestFormatReplicsInfoForLog(unittest.TestCase):
    def test_replica_wal_positions_are_distinct(self):
        replica = ReplicaInfo.from_dict({'sent_lsn': '0/300', 'write_lsn': '0/200', 'replay_lsn': '0/100'})
        self.assertIn('sent_lsn=0/300, write_lsn=0/200, replay_lsn=0/100', format_replics_info_for_log([replica]))

    def test_sent_lsn_is_reported_without_substituting_primary_location(self):
        for sent_lsn, expected in [('0/1234ABCD', '0/1234ABCD'), ('0/0', '0/0'), (None, 'N/A')]:
            with self.subTest(sent_lsn=sent_lsn):
                replica = ReplicaInfo.from_dict({'sent_lsn': sent_lsn, 'primary_location': '0/FFFFFFFF'})
                self.assertIn('sent_lsn=%s' % expected, format_replics_info_for_log([replica]))

    def test_default_and_null_fields(self):
        for replica in (ReplicaInfo(), ReplicaInfo.from_dict({'state': None, 'sync_state': None})):
            self.assertEqual(
                format_replics_info_for_log([replica]),
                'Replicas (1):\n  - unknown: state=unknown, sync=unknown, lag=N/Ams, sent_lsn=N/A, write_lsn=N/A, replay_lsn=N/A',
            )

    def test_zero_lag_is_known(self):
        self.assertIn('lag=0ms', format_replics_info_for_log([ReplicaInfo(replay_lag_msec=0)]))

    def test_empty_list(self):
        result = format_replics_info_for_log([])
        self.assertEqual(result, 'Replicas: none')

    def test_none(self):
        result = format_replics_info_for_log(None)
        self.assertEqual(result, 'Replicas: none')

    def test_single_replica(self):
        replics_info = [
            ReplicaInfo.from_dict({
                'client_hostname': 'replica1.example.com',
                'state': 'streaming',
                'sync_state': 'sync',
                'replay_lag_msec': 5,
            })
        ]
        result = format_replics_info_for_log(replics_info)
        self.assertIn('Replicas (1):', result)
        self.assertIn('replica1.example.com', result)
        self.assertIn('state=streaming', result)
        self.assertIn('sync=sync', result)
        self.assertIn('lag=5ms', result)

    def test_multiple_replicas(self):
        replics_info = [
            ReplicaInfo.from_dict({'client_hostname': 'r1', 'state': 'streaming', 'sync_state': 'sync', 'replay_lag_msec': 0}),
            ReplicaInfo.from_dict({'client_hostname': 'r2', 'state': 'streaming', 'sync_state': 'async', 'replay_lag_msec': 100}),
        ]
        result = format_replics_info_for_log(replics_info)
        self.assertIn('Replicas (2):', result)
        self.assertIn('r1', result)
        self.assertIn('r2', result)


class TestLogSeparator(unittest.TestCase):
    def test_log_separator_info(self):
        with self.assertLogs('src.log_formatters', level='INFO') as cm:
            log_separator(level='info')
        self.assertEqual(len(cm.output), 1)
        self.assertIn('=' * 60, cm.output[0])

    def test_log_separator_warning(self):
        with self.assertLogs('src.log_formatters', level='WARNING') as cm:
            log_separator(level='warning')
        self.assertEqual(len(cm.output), 1)
        self.assertIn('WARNING', cm.output[0])

    def test_log_separator_custom_char_and_length(self):
        with self.assertLogs('src.log_formatters', level='INFO') as cm:
            log_separator(level='info', char='-', length=30)
        self.assertIn('-' * 30, cm.output[0])


class TestLogEvent(unittest.TestCase):
    def test_log_event_warning(self):
        with self.assertLogs(level='WARNING') as cm:
            log_event('SWITCHOVER STARTED')
        self.assertEqual(len(cm.output), 3)
        self.assertIn('SWITCHOVER STARTED', cm.output[1])
        self.assertIn('=' * 60, cm.output[0])
        self.assertIn('=' * 60, cm.output[2])

    def test_log_event_error(self):
        with self.assertLogs(level='ERROR') as cm:
            log_event('FAILOVER: Primary has died', level='error')
        self.assertEqual(len(cm.output), 3)
        self.assertIn('ERROR', cm.output[0])
        self.assertIn('FAILOVER: Primary has died', cm.output[1])

    def test_log_event_with_detail(self):
        with self.assertLogs(level='WARNING') as cm:
            log_event('REWIND', detail='replica1.example.com', level='warning')
        self.assertIn('REWIND: replica1.example.com', cm.output[1])

    def test_log_event_custom_char_and_length(self):
        with self.assertLogs(level='WARNING') as cm:
            log_event('MAINTENANCE', char='-', length=30)
        self.assertIn('-' * 30, cm.output[0])
        self.assertIn('MAINTENANCE', cm.output[1])


if __name__ == '__main__':
    unittest.main()
