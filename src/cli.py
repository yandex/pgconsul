# coding: utf-8
"""
Various utility functions:
    - Zookeeper structures init
    - Scheduled switchover
"""
import argparse
import difflib
import functools
import json
import yaml
import socket
import sys
import logging
import random
from contextlib import closing
from typing import cast

from kazoo.hosts import collect_hosts

from . import read_config, init_logging
from .command_manager import create_command_manager
from .pg import create_postgres
from .zk import create_zk, Zookeeper, ZookeeperException
from .zk_client import create_zk_client
from . import helpers
from . import utils
from .types import ReplicaInfos
from .exceptions import SwitchoverException, FailoverException, PostgresConnectionTimeout, ResetException


MAINTENANCE_ACTIONS = {'enable': 'on', 'disable': 'off', 'get': 'show'}


class ArgumentParser(argparse.ArgumentParser):
    maintenance_mode: argparse.Action | None = None

    def parse_known_args(self, args=None, namespace=None):
        if self.maintenance_mode is None:
            return super().parse_known_args(args, namespace)

        arguments = list(sys.argv[1:] if args is None else args)
        leading = arguments[1:] if arguments[:1] == ['--'] else arguments
        namespace = argparse.Namespace(mode=None) if namespace is None else namespace
        commands = cast(dict[str, tuple[str, str]], self.maintenance_mode.choices)
        # Consume a leading action so argparse only accepts options afterwards.
        if leading and not leading[0].startswith('-'):
            self._check_value(self.maintenance_mode, leading[0])
            namespace.mode = leading[0]
            arguments = leading[1:]

        opts, remaining = super().parse_known_args(arguments, namespace)
        if opts.mode is not None and leading and leading[0].startswith('-') and not remaining:
            command = commands[opts.mode][1]
            print(
                f"Deprecated: Replace '-m/--mode {opts.mode}' with positional '{command}' "
                f"(recommended syntax: 'mnt {command}'); keep all other options unchanged.",
                file=sys.stderr,
            )
        opts.mode = commands[opts.mode][0] if opts.mode is not None else 'enable'
        return opts, remaining

    def _check_value(self, action, value):
        try:
            super()._check_value(action, value)
        except argparse.ArgumentError:
            matches = difflib.get_close_matches(str(value), [str(choice) for choice in action.choices], n=1, cutoff=0.5)
            if matches:
                option = f' {action.option_strings[0]}' if action.option_strings else ''
                self.exit(2, f"The most similar command is '{self.prog}{option} {matches[0]}'\n")
            self.exit(2, f"See '{self.prog} --help' for help.\n")


class ParseMaintenanceMode(argparse.Action):
    def __call__(self, parser, namespace, values, option_string=None):
        if values is None:
            return
        if option_string is None:
            parser.error('action must precede its options')
        if namespace.mode is not None:
            parser.error('maintenance action is specified more than once')
        namespace.mode = values


class ParseHosts(argparse.Action):
    """
    Check validity of provided hostnames
    """

    def __call__(self, parser, namespace, values, option_string=None):
        for value in values:
            try:
                socket.getaddrinfo(value, 0)
            except Exception as exc:
                raise ValueError('invalid hostname: %s: %s' % (value, exc))
            namespace.members.append(value)


def entry():
    """
    Entry point.
    """
    opts = parse_args()
    conf = read_config(
        filename=opts.config_file,
        options=opts,
    )
    init_logging(conf, is_foreground=True)
    try:
        if opts.command is not None:
            select_zk_host(conf)
        opts.action(opts, conf)
    except (KeyboardInterrupt, EOFError):
        logging.error('abort')
        sys.exit(1)
    except RuntimeError as err:
        logging.error(err)
        sys.exit(1)
    except Exception as exc:
        logging.exception(exc)
        sys.exit(1)


def _create_cli_zk(config):
    return create_zk(config=config, lock_contender_name=helpers.get_cli_lock_contender_name())


def select_zk_host(conf):
    """Choose a reachable ZooKeeper host for this CLI invocation."""
    hosts, chroot = collect_hosts(conf.get('global', 'zk_hosts'))
    if not hosts:
        raise RuntimeError('No ZooKeeper hosts configured')
    random.shuffle(hosts)
    timeout = conf.getfloat('global', 'zk_cli_connect_timeout', fallback=conf.getfloat('global', 'zk_session_timeout') / len(hosts))
    if timeout <= 0:
        raise ValueError('zk_cli_connect_timeout must be positive')

    for host, port in hosts:
        endpoint = f'[{host}]:{port}{chroot or ""}' if ':' in host else f'{host}:{port}{chroot or ""}'
        client = create_zk_client(conf, path_prefix='', hosts=endpoint, timeout=timeout, connection_retry_max_tries=0)
        try:
            if client.init():
                conf.set('global', 'zk_hosts', endpoint)
                logging.info('Selected ZooKeeper host for CLI: %s', endpoint)
                return
        except Exception as exc:
            logging.warning('Cannot connect to ZooKeeper host %s: %s', endpoint, exc)
        finally:
            client.close()

    raise RuntimeError('Could not connect to any ZooKeeper host')


def maintenance_enabled(zk: Zookeeper):
    """
    Returns True if all hosts confirmed that maintenance is enabled.
    """
    for host in zk.get_alive_hosts():
        if zk.get_host_maintenance_status(host) != 'enable':
            return False
    return True


def maintenance_disabled(zk: Zookeeper):
    """
    Common maintenance node should be deleted
    """
    return zk.get_maintenance_status() is None


def _wait_maintenance_enabled(zk: Zookeeper, timeout):
    is_maintenance_enabled = functools.partial(maintenance_enabled, zk)
    if not helpers.await_for(is_maintenance_enabled, timeout, 'enabling maintenance mode'):
        # Return cluster to last state, i.e. disable maintenance.
        zk.write_maintenance_status('disable')
        raise TimeoutError
    logging.info('Success')


def _wait_maintenance_disabled(zk: Zookeeper, timeout):
    is_maintenance_disabled = functools.partial(maintenance_disabled, zk)
    if not helpers.await_for(is_maintenance_disabled, timeout, 'disabling maintenance mode'):
        # Return cluster to the last state, i.e. enable maintenance.
        # There is obvious race condition between time when primary deletes this node
        # and we write value here. We assume that big timeout will help us here.
        zk.write_maintenance_status('enable')
        raise TimeoutError
    logging.info('Success')


def enable_maintenance(zk: Zookeeper, timeout, wait_all):
    zk.write_maintenance_status('enable')
    if wait_all:
        _wait_maintenance_enabled(zk, timeout)


def maintenance(opts, conf):
    """
    Enable or disable maintenance mode.
    """
    with _create_cli_zk(config=conf) as zk:
        if opts.mode == 'enable':
            enable_maintenance(zk, opts.timeout, opts.wait_all)
        elif opts.mode == 'disable':
            zk.write_maintenance_status('disable')
            if opts.wait_all:
                _wait_maintenance_disabled(zk, opts.timeout)
        elif opts.mode == 'get':
            val = zk.get_maintenance_status() or 'disable'
            print('{val}d'.format(val=val))


def pg_restart(opts, conf):
    if opts.timeout <= 0:
        raise RuntimeError('Restart timeout must be positive')

    with closing(create_postgres(conf, create_command_manager(conf))) as db, _create_cli_zk(conf) as zk:
        if not db.is_alive():
            raise RuntimeError('Local PostgreSQL is unavailable')
        hostname = helpers.get_hostname()
        try:
            if not zk.try_enable_maintenance():
                raise RuntimeError('A cluster maintenance operation already exists')
        except (ZookeeperException, RuntimeError):
            logging.error('Could not enable cluster maintenance before PostgreSQL restart')
            raise

        def maintenance_confirmed():
            hosts = zk.get_alive_hosts(catch_except=False)
            return bool(hosts) and all(zk.get_host_maintenance_status(host) == 'enable' for host in {hostname, *hosts})

        def disable_maintenance():
            try:
                if zk.write_maintenance_status('disable'):
                    return True
                logging.error('Could not disable cluster maintenance')
            except ZookeeperException:
                logging.exception('Could not disable cluster maintenance')
            return False

        def postgres_ready():
            try:
                return db.is_alive()
            except PostgresConnectionTimeout:
                return False

        try:
            if not helpers.await_for(maintenance_confirmed, opts.timeout, 'maintenance confirmation'):
                raise RuntimeError('Cluster did not confirm maintenance mode')
        except (Exception, KeyboardInterrupt):
            logging.error('Could not confirm cluster maintenance before PostgreSQL restart')
            disable_maintenance()
            raise

        try:
            db.checkpoint()
        except (Exception, KeyboardInterrupt):
            logging.error('Could not complete PostgreSQL checkpoint before restart')
            disable_maintenance()
            raise

        if zk.get_maintenance_status() != 'enable':
            raise RuntimeError('Maintenance mode was removed before PostgreSQL restart')
        try:
            if db.stop_postgresql(timeout=opts.timeout) != 0:
                raise RuntimeError('Could not stop PostgreSQL')
            if db.start_postgresql(timeout=opts.timeout) != 0:
                raise RuntimeError('Could not start PostgreSQL')
            if not helpers.await_for(postgres_ready, opts.timeout, 'PostgreSQL readiness'):
                raise RuntimeError('PostgreSQL did not become ready after restart')
        except (Exception, KeyboardInterrupt):
            logging.warning('Leaving cluster maintenance enabled after an unconfirmed restart')
            raise

        if not disable_maintenance():
            raise RuntimeError('PostgreSQL restarted but cluster maintenance could not be disabled')


def initzk(opts, conf):
    """
    Creates structures in zk.MEMBERS_PATH corresponding
    to members` names or checks if it has been done earlier.
    """
    try:
        zk: Zookeeper = _create_cli_zk(config=conf)
    except Exception as exc:
        # ZK is unreachable: connection failure is indistinguishable from "not initialized".
        if opts.test:
            logging.exception('Could not connect to ZK (KazooTimeoutError)')
            sys.exit(2)
        path = f'{Zookeeper.MEMBERS_PATH}/{opts.members[0]}'
        raise RuntimeError(f'Could not create path "{path}" in ZK') from exc
    with zk:
        for host in opts.members:
            if opts.test:
                path = zk.get_member_path(host)
                logging.debug(f'Fetching path "{path}"...')
                if not zk.member_exists(host):
                    logging.debug(f'Path "{path}" not found in ZK, initialization has not been performed earlier')
                    sys.exit(2)
            else:
                path = zk.get_member_path(host)
                logging.debug('creating "%s"...', path)
                if not zk.ensure_member(host):
                    raise RuntimeError(f'Could not create path "{path}" in ZK')
        if opts.test:
            logging.debug('Initialization for all fqdns has been performed earlier')
        else:
            logging.debug('ZK structures are initialized')


def switchover(opts, conf):
    """
    Perform planned switchover.
    """
    if opts.yes:
        logging.warning('The -y/--yes option is deprecated and will be removed soon')
    try:
        switch = utils.Switchover(
            conf=conf, primary=opts.primary, timeline=opts.timeline, new_primary=opts.destination, timeout=opts.timeout, from_cli=True,
        )
        if opts.reset:
            return switch.reset(force=True)
        is_switchover_possible = switch.plan_switchover()
        if not is_switchover_possible:
            sys.exit(1)
        plan = switch.plan()
        logging.info('switchover %s (timeline: %s)', plan.primary, plan.timeline)
        # perform returns False on soft-fail.
        # right now it happens when an unexpected host has become
        # the new primary instead of intended sync replica.
        if not switch.is_possible():
            logging.error('Switchover is impossible now.')
            sys.exit(1)
        if not switch.perform(opts.replicas, block=opts.block):
            sys.exit(2)
    except SwitchoverException as exc:
        logging.error('unable to switchover: %s', exc)
        sys.exit(1)


def failover(opts, conf):
    """
    Operations during failover.
    """
    try:
        fail = utils.Failover(conf=conf, lock_contender_name=helpers.get_cli_lock_contender_name())
        if opts.reset:
            return fail.reset()
    except FailoverException as exc:
        logging.error('unable to reset failover state: %s', exc)
        sys.exit(1)


def reset_all(opts, conf):
    """
    Resets all nodes in ZK, except for zk.MEMBERS_PATH
    """
    with _create_cli_zk(config=conf) as zk:
        logging.debug("resetting all ZK nodes")
        all_nodes = zk.get_root_children()
        if all_nodes is None:
            logging.error("Could not get nodes to reset")
            all_nodes = []
        nodes_to_delete = [x for x in all_nodes if x not in (zk.MEMBERS_PATH, zk.MAINTENANCE_PATH)]
        if not opts.force:
            prompt = f'Nodes to delete: {", ".join(nodes_to_delete + [zk.MAINTENANCE_PATH])}\n' \
                     f'This is a potentially dangerous action. Proceed [y/n]?\n'
            ans = input(prompt)
            if ans == 'n':
                return
            elif ans != 'y':
                print('Incorrect value, please type "y" or "n"')
                return
        enable_maintenance(zk, opts.timeout, True)
        for node in nodes_to_delete:
            logging.debug(f'resetting path "{node}"')
            if not zk.delete(node, recursive=True):
                raise ResetException(f'Could not reset node "{node}" in ZK')

        logging.debug(f'resetting path "{zk.MAINTENANCE_PATH}"')
        try:
            zk.write_maintenance_status('disable')
            # An in-flight enable iteration may add a child; daemons will retry after seeing disable.
            zk.delete_maintenance()
            deleted = helpers.await_for(
                functools.partial(maintenance_disabled, zk), opts.timeout, 'deleting maintenance node'
            )
        except ZookeeperException as exc:
            raise ResetException(f'Could not reset node "{zk.MAINTENANCE_PATH}" in ZK') from exc
        if not deleted:
            raise ResetException(f'Could not reset node "{zk.MAINTENANCE_PATH}" in ZK')
        logging.debug("ZK structures are reset")


def show_info(opts, conf):
    """
    Show cluster's information
    """
    info = _show_info(opts, conf)
    if info is not None:
        if opts.json:
            print(json.dumps(info, sort_keys=True, indent=4))
        else:
            print(yaml.dump(info, sort_keys=True, indent=4))


def _show_info(opts, conf):
    with _create_cli_zk(config=conf) as zk:
        state = zk.get_state()
        zk_state = state.to_dict()
        zk_state['primary'] = zk_state.pop('lock_holder')  # rename field name to avoid misunderstandings
        maintenance_path = zk.MAINTENANCE_PATH
        last_failover_path = zk.LAST_FAILOVER_TIME_PATH
    if state.maintenance.status is None:
        zk_state[maintenance_path] = None

    if opts.short:
        return {
            'alive': zk_state['alive'],
            'primary': zk_state['primary'],
            'last_failover_time': zk_state[last_failover_path],
            'maintenance': zk_state[maintenance_path],
            'replics_info': _short_replica_infos(state.replics_info),
        }

    db_state = _get_db_state(conf)
    return {**db_state, **zk_state}


def _get_db_state(conf):
    fname = '%s/.pgconsul_db_state.cache' % conf.get('global', 'working_dir')
    try:
        with open(fname, 'r') as fobj:
            return json.loads(fobj.read())
    except Exception:
        logging.info("Can't load pgconsul status from %s, skipping", fname)
        return dict()


def _short_replica_infos(replics: ReplicaInfos | None) -> dict[str, str]:
    ret: dict[str, str] = {}
    if replics is None:
        return ret
    for replica in replics:
        ret[replica.require('client_hostname')] = ', '.join(
            [
                replica.require('state'),
                'sync_state {0}'.format(replica.require('sync_state')),
                'replay_lag_msec {0}'.format(replica.require('replay_lag_msec')),
            ]
        )
    return ret


def parse_args():
    """
    Parse multiple commands.
    """
    arg = ArgumentParser(
        description="""
        pgconsul utility
        """
    )
    arg.add_argument(
        '-c',
        '--config',
        dest='config_file',
        type=str,
        metavar='<path>',
        default='/etc/pgconsul.conf',
        help='path to pgconsul main config file',
    )
    arg.add_argument(
        '--zk',
        type=str,
        dest='zk_hosts',
        metavar='<fqdn:port>,[<fqdn:port>,...]',
        help='override config zookeeper connection string',
    )
    arg.add_argument(
        '--zk-prefix',
        metavar='<path>',
        type=str,
        dest='zk_lockpath_prefix',
        help='override config zookeeper path prefix',
    )
    arg.set_defaults(action=lambda *_: arg.print_help())

    subarg = arg.add_subparsers(
        dest='command',
        help='possible actions', title='subcommands', description='for more info, see <subcommand> -h'
    )

    # Init ZK command
    initzk_arg = subarg.add_parser('initzk', help='define zookeeper structures')
    initzk_arg.add_argument(
        'members',
        metavar='<fqdn> [<fqdn> ...]',
        action=ParseHosts,
        default=[],
        nargs='+',
        help='Space-separated list of cluster members hostnames',
    )
    initzk_arg.add_argument(
        '-t',
        '--test',
        action='store_true',
        default=False,
        help='Check if zookeeper initialization had already been performed for given hosts. Returns 0 if it had.',
    )
    initzk_arg.set_defaults(action=initzk)

    maintenance_arg = subarg.add_parser('maintenance', aliases=['maint', 'mnt'], help='maintenance mode', usage='%(prog)s [ACTION] [OPTIONS]')
    maintenance_commands = {
        name: (mode, command)
        for mode, command in MAINTENANCE_ACTIONS.items()
        for name in (command, mode)
    }
    legacy_modes = (*MAINTENANCE_ACTIONS, 'show')
    maintenance_arg.maintenance_mode = maintenance_arg.add_argument(
        'mode', nargs='?', choices=maintenance_commands, action=ParseMaintenanceMode,
        help='Enable, disable or show maintenance mode'
    )
    maintenance_arg.add_argument(
        '-m', '--mode', choices=legacy_modes, action=ParseMaintenanceMode,
        help='Deprecated: use a positional maintenance action instead'
    )
    maintenance_arg.add_argument(
        '-w',
        '--wait_all',
        help='Wait for all alive high-availability hosts finish entering/exiting maintenance mode',
        action='store_true',
        default=False,
    )
    maintenance_arg.add_argument(
        '-t', '--timeout', help='Set timeout for maintenance command with --wait_all option', type=int, default=5 * 60
    )
    maintenance_arg.set_defaults(action=maintenance)

    restart_arg = subarg.add_parser('restart', help='restart local PostgreSQL in cluster maintenance mode')
    restart_arg.add_argument('service', choices=('postgresql', 'pg'), help='local PostgreSQL service')
    restart_arg.add_argument(
        '-t', '--timeout', type=int, default=5 * 60,
        help='seconds for each wait and any %%t in pg_stop or pg_start (default: 300)',
    )
    restart_arg.set_defaults(action=pg_restart)

    # Info command
    info_arg = subarg.add_parser('info', help='info about cluster')
    info_arg.add_argument(
        '-s',
        '--short',
        help='short output from zookeeper',
        action='store_true',
        default=False,
    )
    info_arg.add_argument(
        '-j',
        '--json',
        help='show output in json format',
        action='store_true',
        default=False,
    )
    info_arg.set_defaults(action=show_info)

    # Scheduled switchover command
    switch_arg = subarg.add_parser(
        'switchover',
        help='perform graceful switchover',
        description="""
        Perform graceful switchover of the current primary.
        The default is to auto-detect its hostname and
        timeline in ZK.
        This behaviour can be overridden with options below.
        """,
    )
    switch_arg.add_argument('-d', '--destination', help='sets host where to switch', default=None, metavar='<fqdn>')
    switch_arg.add_argument(
        '-b', '--block', help='block until switchover completes or fails', default=False, action='store_true'
    )
    switch_arg.add_argument(
        '-t',
        '--timeout',
        help='limit each step to this amount of seconds',
        type=int,
        default=60,
        metavar='<sec>',
    )
    switch_arg.add_argument(
        '-y', '--yes', help='deprecated; confirmation is assumed', default=False, action='store_true'
    )
    switch_arg.add_argument(
        '-r',
        '--reset',
        help='reset switchover state in ZK (potentially disruptive)',
        default=False,
        action='store_true',
    )
    switch_arg.add_argument(
        '--replicas',
        help='if in blocking mode, wait until this number of replicas become online',
        type=int,
        default=None,
        metavar='<int>',
    )
    switch_arg.add_argument('--primary', help='override current primary hostname', default=None, metavar='<fqdn>')
    switch_arg.add_argument('--timeline', help='override current primary timeline', default=None, metavar='<fqdn>')
    switch_arg.set_defaults(action=switchover)

    fail_arg = subarg.add_parser(
        'failover',
        help='operations on failover state',
        description="""
           Change state of current failover.
           """,
    )
    fail_arg.add_argument(
        '-r',
        '--reset',
        help='reset failover state in ZK (potentially disruptive)',
        default=False,
        action='store_true',
    )
    fail_arg.set_defaults(action=failover)

    reset_all_arg = subarg.add_parser('reset-all', help='reset all nodes except members')
    reset_all_arg.add_argument(
        '-f',
        '--force',
        help='do not prompt',
        default=False,
        action='store_true',
    )
    reset_all_arg.add_argument(
        '-t', '--timeout', help='Set timeout for reset all command', type=int, default=5 * 60
    )
    reset_all_arg.set_defaults(action=reset_all)

    try:
        opts = arg.parse_args()
    except ValueError as err:
        arg.exit(message='%s\n' % err)
        exit(1)
    return opts
