from configparser import RawConfigParser
from unittest.mock import MagicMock, call, patch

import pytest

from src import cli


def make_config(hosts='unreachable:2181,reachable:2181'):
    conf = RawConfigParser()
    conf['global'] = {'zk_hosts': hosts, 'zk_session_timeout': '10'}
    return conf


def test_select_zk_host_tries_each_host_and_closes_probe():
    conf = make_config()
    first, second = MagicMock(), MagicMock()
    first.init.return_value = False
    second.init.return_value = True

    with patch.object(cli, 'collect_hosts', return_value=([('unreachable', 2181), ('reachable', 2181)], None)), \
         patch.object(cli.random, 'shuffle'), patch.object(cli, 'create_zk_client', side_effect=[first, second]) as factory:
        cli.select_zk_host(conf)

    assert factory.call_args_list == [
        call(conf, path_prefix='', hosts='unreachable:2181', timeout=5.0, connection_retry_max_tries=0),
        call(conf, path_prefix='', hosts='reachable:2181', timeout=5.0, connection_retry_max_tries=0),
    ]
    assert conf.get('global', 'zk_hosts') == 'reachable:2181'
    first.close.assert_called_once_with()
    second.close.assert_called_once_with()


def test_select_zk_host_preserves_chroot_and_custom_timeout():
    conf = make_config('[2001:db8::1]:2281/pgconsul')
    conf.set('global', 'zk_cli_connect_timeout', '2')
    client = MagicMock()
    client.init.return_value = True

    with patch.object(cli, 'collect_hosts', return_value=([('2001:db8::1', 2281)], '/pgconsul')), \
         patch.object(cli, 'create_zk_client', return_value=client) as factory:
        cli.select_zk_host(conf)

    factory.assert_called_once_with(conf, path_prefix='', hosts='[2001:db8::1]:2281/pgconsul', timeout=2.0, connection_retry_max_tries=0)
    assert conf.get('global', 'zk_hosts') == '[2001:db8::1]:2281/pgconsul'
    client.close.assert_called_once_with()


def test_select_zk_host_keeps_original_list_if_all_fail():
    conf = make_config()
    first, second = MagicMock(), MagicMock()
    first.init.return_value = False
    second.init.side_effect = TimeoutError('connection timed out')

    with patch.object(cli, 'collect_hosts', return_value=([('unreachable', 2181), ('reachable', 2181)], None)), \
         patch.object(cli.random, 'shuffle'), patch.object(cli, 'create_zk_client', side_effect=[first, second]):
        with pytest.raises(RuntimeError, match='Could not connect to any ZooKeeper host'):
            cli.select_zk_host(conf)

    assert conf.get('global', 'zk_hosts') == 'unreachable:2181,reachable:2181'
    first.close.assert_called_once_with()
    second.close.assert_called_once_with()
