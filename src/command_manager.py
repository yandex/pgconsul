from contextlib import ExitStack
import logging
import subprocess
import tempfile

from dataclasses import dataclass
from configparser import RawConfigParser
from typing import IO, Literal

from . import helpers


_substitutions = {
    'pgdata': '%p',
    'primary_host': '%m',
    'timeout': '%t',
    'argument': '%a',
}


@dataclass
class Commands:
    promote: str
    rewind: str
    get_control_parameter: str
    pg_start: str
    pg_stop: str
    pg_stop_nowait: str
    pg_status: str
    pg_reload: str
    pooler_start: str
    pooler_stop: str
    pooler_status: str
    list_clusters: str
    generate_recovery_conf: str


@helpers.decorate_all_class_methods(helpers.func_name_logger)
class CommandManager:
    def __init__(self, commands: Commands):
        self._commands = commands
        self._pg_start: subprocess.Popen | None = None
        self._pg_stop: subprocess.Popen | None = None
        self._pg_rewind: tuple[subprocess.Popen[bytes], str, IO[str]] | None = None

    def _prepare_command(self, command_name: str, **kwargs):
        command: str = getattr(self._commands, command_name)
        for arg_name, arg_value in kwargs.items():
            command = command.replace(_substitutions[arg_name], str(arg_value))
        return command

    def _exec_command(self, command_name: str, save_output=False, **kwargs):
        command = self._prepare_command(command_name, **kwargs)
        return helpers.subprocess_call(command, save_output=save_output)

    def promote(self, pgdata):
        return self._exec_command('promote', pgdata=pgdata)

    def request_rewind(self, pgdata: str, primary_host: str) -> None:
        command = self._prepare_command('rewind', pgdata=pgdata, primary_host=primary_host)
        # A regular file lets the child write between polls without filling a pipe.
        with ExitStack() as stack:
            output = stack.enter_context(tempfile.TemporaryFile(mode='w+', encoding='utf-8', errors='replace'))
            process = subprocess.Popen(command, shell=True, stdout=output, stderr=subprocess.STDOUT)
            self._pg_rewind = (process, pgdata, output)
            stack.pop_all()

    def poll_rewind(self, *, wait: bool = False) -> tuple[str, int] | Literal['running'] | None:
        if self._pg_rewind is None:
            return None
        process, pgdata, output = self._pg_rewind
        status = process.wait() if wait else process.poll()
        if status is None:
            return 'running'

        self._pg_rewind = None
        log = logging.error if status else logging.debug
        with output:
            output.seek(0)
            for line in output:
                if line != '\n':
                    log('%s', line.rstrip('\n'))
        return pgdata, status

    def get_control_parameter(self, pgdata, parameter, preproc=None, log=True):
        command = self._prepare_command('get_control_parameter', pgdata=pgdata, argument=parameter)
        logging.debug('Trying execute command: %s', command)
        res = helpers.subprocess_popen(command, log_cmd=log)
        if not res:
            return None
        (stdout, stderr) = res.communicate()
        if res.returncode != 0:
            logging.error('error occured with command %s', command)
            logging.debug('stderr: %s', stderr.decode('utf-8').strip())
            logging.debug('stdout: %s', stdout.decode('utf-8').strip())
            return None

        logging.debug('stdout: %s', stdout.decode('utf-8').strip())
        value = stdout.decode('utf-8').split(':')[-1].strip()
        if preproc:
            return preproc(value)
        else:
            return value

    def list_clusters(self, log=True):
        command = self._prepare_command('list_clusters')
        res = helpers.subprocess_popen(command, log_cmd=log)
        if not res:
            return None
        output, _ = res.communicate()
        return output.decode('utf-8').rstrip('\n').split('\n')

    def start_postgresql(self, timeout, pgdata):
        return self._exec_command('pg_start', timeout=timeout, pgdata=pgdata)

    def request_postgresql_start(self, timeout, pgdata) -> None:
        command = self._prepare_command('pg_start', timeout=timeout, pgdata=pgdata)
        self._pg_start = subprocess.Popen(command, shell=True, stdout=subprocess.DEVNULL)

    def postgresql_start_pending(self) -> bool:
        if self._pg_start is None:
            return False
        status = self._pg_start.poll()
        if status is None:
            return True
        logging.debug('PostgreSQL start command exited with code %s', status)
        self._pg_start = None
        return False

    def stop_postgresql(self, timeout, pgdata, wait=True):
        command = 'pg_stop' if wait else 'pg_stop_nowait'
        return self._exec_command(command, timeout=timeout, pgdata=pgdata)

    def request_postgresql_stop(self, timeout: float, pgdata: str) -> None:
        if self._pg_stop is None:
            command = self._prepare_command('pg_stop_nowait', timeout=timeout, pgdata=pgdata)
            self._pg_stop = subprocess.Popen(command, shell=True, stdout=subprocess.DEVNULL)

    def poll_postgresql_stop(self, *, consume: bool = True) -> int | Literal['running'] | None:
        if self._pg_stop is None:
            return None
        status = self._pg_stop.poll()
        if status is None:
            return 'running'
        if not consume:
            return status
        self._pg_stop = None
        if status:
            logging.error('PostgreSQL stop command exited with code %s', status)
        return status

    def get_postgresql_status(self, pgdata):
        return self._exec_command('pg_status', pgdata=pgdata)

    def reload_postgresql(self, pgdata):
        return self._exec_command('pg_reload', pgdata=pgdata)

    def start_pooler(self):
        return self._exec_command('pooler_start')

    def stop_pooler(self):
        return self._exec_command('pooler_stop')

    def get_pooler_status(self):
        return self._exec_command('pooler_status')

    def generate_recovery_conf(self, filepath, primary_host):
        return self._exec_command('generate_recovery_conf', pgdata=filepath, primary_host=primary_host)


def build_command_manager_config(config: RawConfigParser) -> Commands:
    """Build Commands from the 'commands' section of an INI config."""
    if not config.has_section('commands'):
        raise ValueError('No commands section in config')
    pg_stop = config.get('commands', 'pg_stop')
    pg_stop_nowait = config.get('commands', 'pg_stop_nowait')
    if '%w' in pg_stop:
        # Preserve old pg_ctl configurations until both stop commands are deployed.
        pg_stop_nowait = pg_stop.replace('%w', '-W')
        pg_stop = pg_stop.replace('%w', '-w')
    return Commands(
        promote=config.get('commands', 'promote'),
        rewind=config.get('commands', 'rewind'),
        get_control_parameter=config.get('commands', 'get_control_parameter'),
        pg_start=config.get('commands', 'pg_start'),
        pg_stop=pg_stop,
        pg_stop_nowait=pg_stop_nowait,
        pg_status=config.get('commands', 'pg_status'),
        pg_reload=config.get('commands', 'pg_reload'),
        pooler_start=config.get('commands', 'pooler_start'),
        pooler_stop=config.get('commands', 'pooler_stop'),
        pooler_status=config.get('commands', 'pooler_status'),
        list_clusters=config.get('commands', 'list_clusters'),
        generate_recovery_conf=config.get('commands', 'generate_recovery_conf'),
    )


def create_command_manager(config: RawConfigParser) -> CommandManager:
    """Factory: build a CommandManager from config."""
    return CommandManager(build_command_manager_config(config))
