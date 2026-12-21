import sys
from unittest.mock import patch

import pytest

with patch('src.read_config', create=True), patch('src.init_logging', create=True):
    from src import cli


DEPRECATION = "Deprecated: Use 'mnt {replacement}' instead; keep all other options unchanged.\n"


def run_cli(arguments):
    with patch.object(sys, 'argv', ['pgconsul-util', *arguments.split()]), patch.object(cli, 'select_zk_host'):
        cli.entry()


@pytest.fixture
def cli_zk():
    with patch.object(cli, 'read_config'), patch.object(cli, 'init_logging'), patch.object(cli, 'create_zk') as create_zk:
        yield create_zk.return_value.__enter__.return_value


@pytest.mark.parametrize('arguments, mode, replacement', [
    ('mnt', 'enable', None),
    ('mnt on', 'enable', None),
    ('mnt enable', 'enable', None),
    ('mnt off', 'disable', None),
    ('mnt disable', 'disable', None),
    ('mnt off --timeout=0', 'disable', None),
    ('maintenance', 'enable', 'on'),
    ('maint', 'enable', 'on'),
    ('maintenance -m enable', 'enable', 'on'),
    ('maint --mode disable', 'disable', 'off'),
    ('maintenance -m enable --mode disable', 'disable', 'off'),
    ('maint --mode=disable -menable', 'enable', 'on'),
])
def test_maintenance_writes_requested_mode(cli_zk, capsys, arguments, mode, replacement):
    run_cli(arguments)
    cli_zk.write_maintenance_status.assert_called_once_with(mode)
    cli_zk.get_maintenance_status.assert_not_called()
    cli_zk.get_alive_hosts.assert_not_called()
    output = capsys.readouterr()
    assert output.out == ''
    assert output.err == (DEPRECATION.format(replacement=replacement) if replacement else '')


@pytest.mark.parametrize('arguments, status, expected', [
    ('mnt show', 'enable', 'enabled'),
    ('mnt get', None, 'disabled'),
    ('mnt show -w -t 0', 'disable', 'disabled'),
    ('maintenance -m show', 'enable', 'enabled'),
    ('maint --mode=get', 'disable', 'disabled'),
    ('maintenance --mode get', None, 'disabled'),
])
def test_status_is_read_only_and_warning_stays_on_stderr(cli_zk, capsys, arguments, status, expected):
    cli_zk.get_maintenance_status.return_value = status
    run_cli(arguments)
    cli_zk.get_maintenance_status.assert_called_once_with()
    cli_zk.write_maintenance_status.assert_not_called()
    output = capsys.readouterr()
    assert output.out == expected + '\n'
    assert output.err == ('' if arguments.startswith('mnt ') else DEPRECATION.format(replacement='show'))


@pytest.mark.parametrize('arguments, mode, timeout', [
    ('mnt -w', 'enable', 300),
    ('mnt on -t 10 -w', 'enable', 10),
    ('mnt off -w -t 60', 'disable', 60),
    ('mnt disable --timeout=-1 --wait_all', 'disable', -1),
    ('maint -w --mode enable', 'enable', 300),
    ('maintenance -m disable --wait_all --timeout=60', 'disable', 60),
])
def test_wait_uses_requested_timeout(cli_zk, arguments, mode, timeout):
    with patch.object(cli.helpers, 'await_for', return_value=True) as wait:
        run_cli(arguments)
    cli_zk.write_maintenance_status.assert_called_once_with(mode)
    wait.assert_called_once()
    assert wait.call_args.args[1] == timeout


@pytest.mark.parametrize('arguments', ['mnt off', 'maintenance -m disable'])
def test_cluster_options_preserved(capsys, arguments):
    with patch.object(cli, 'read_config') as read_config, patch.object(cli, 'init_logging'), patch.object(cli, 'create_zk') as create_zk:
        run_cli(f'-c off --zk mnt --zk-prefix maintenance {arguments} -t 60')
    opts = read_config.call_args.kwargs['options']
    read_config.assert_called_once_with(filename='off', options=opts)
    assert (opts.zk_hosts, opts.zk_lockpath_prefix, opts.timeout) == ('mnt', 'maintenance', 60)
    create_zk.assert_called_once()
    assert create_zk.call_args.kwargs['config'] is read_config.return_value
    assert capsys.readouterr().err == ('' if arguments == 'mnt off' else DEPRECATION.format(replacement='off'))


def rejected_command(arguments, capsys):
    with patch.object(cli, 'read_config') as read_config, patch.object(cli, 'create_zk') as create_zk:
        with pytest.raises(SystemExit) as error:
            run_cli(arguments)
    assert error.value.code == 2
    read_config.assert_not_called()
    create_zk.assert_not_called()
    output = capsys.readouterr()
    assert output.out == ''
    assert 'Deprecated:' not in output.err
    return output.err


@pytest.mark.parametrize('arguments, message', [
    ('mnt -w off -t 60', 'action must precede its options'),
    ('mnt --timeout=60 on', 'action must precede its options'),
    ('mnt -- off', 'action must precede its options'),
    ('mnt -w -- off', 'action must precede its options'),
    ('mnt -m show', 'unrecognized arguments: -m'),
    ('mnt --mode disable', 'unrecognized arguments: --mode'),
    ('mnt --mode=enable', 'unrecognized arguments: --mode=enable'),
    ('mnt on -m enable', 'unrecognized arguments: -m'),
    ('mnt on off', 'unrecognized arguments: off'),
    ('mnt on --unknown', 'unrecognized arguments: --unknown'),
    ('mnt off -c custom.conf', 'unrecognized arguments: -c'),
    ('mnt off --zk zk:2181', 'unrecognized arguments: --zk'),
    ('mnt show --zk-prefix /cluster', 'unrecognized arguments: --zk-prefix'),
    ('maintenance on', 'unrecognized arguments: on'),
    ('maint -w off', 'unrecognized arguments: off'),
    ('maintenance -m enable off', 'unrecognized arguments: off'),
    ('maint -m on', 'not a valid value'),
    ('maintenance --mode=off', 'not a valid value'),
    ('mnt -t invalid', 'invalid int value'),
    ('mnt off -w -t 0', 'expected a positive timeout or -1'),
    ('mnt on --wait_all --timeout=-2', 'expected a positive timeout or -1'),
    ('maintenance -m disable -w -t 0', 'expected a positive timeout or -1'),
])
def test_invalid_arguments_rejected_before_config_or_zk(capsys, arguments, message):
    assert message in rejected_command(arguments, capsys)


@pytest.mark.parametrize('arguments, command, suggestion', [
    ('switcover', 'pgconsul-util', 'switchover'),
    ('mnt om', 'pgconsul-util mnt', 'on'),
    ('mnt of', 'pgconsul-util mnt', 'off'),
    ('mnt g', 'pgconsul-util mnt', 'get'),
    ('mnt disabled', 'pgconsul-util mnt', 'disable'),
    ('maintenance -m enabled', 'pgconsul-util maintenance', 'enable'),
    ('maint --mode shwo', 'pgconsul-util maintenance', 'show'),
    ('mnt zzzzzzzz', 'pgconsul-util mnt', None),
])
def test_typo_shows_help_and_only_suggests_close_matches(capsys, arguments, command, suggestion):
    error = rejected_command(arguments, capsys)
    assert f"See '{command} --help'." in error
    if suggestion:
        assert error.endswith(f'The most similar command is\n        {suggestion}\n')
    else:
        assert 'The most similar command' not in error


@pytest.mark.parametrize('command, flags', [
    ('', ['--config', '--zk', '--zk-prefix']),
    ('switchover', ['--destination', '--block', '--timeout', '--yes', '--reset']),
    ('info', ['--short', '--json']),
    ('mnt', ['mnt [ACTION] [OPTIONS]', '--wait_all', '--timeout TIMEOUT', '{on,enable,off,disable,show,get}']),
    ('maintenance', ['pgconsul-util maintenance', '--mode', '--wait_all', '--timeout', 'Deprecated: use mnt']),
    ('maint', ['pgconsul-util maintenance', '--mode', 'Deprecated: use mnt']),
])
def test_command_help(capsys, command, flags):
    with pytest.raises(SystemExit) as error:
        run_cli(f'{command} --help')
    assert error.value.code == 0
    help_text = capsys.readouterr().out
    assert all(flag in help_text for flag in flags)
    if command == 'mnt':
        assert '--mode' not in help_text
        assert 'Deprecated:' not in help_text
