import logging
import time
from configparser import RawConfigParser
from dataclasses import dataclass

from .exceptions import PostgresConnectionError
from .pg import Postgres
from .zk import Zookeeper


@dataclass
class ReplicationManagerConfig:
    primary_unavailability_timeout: float


class ReplicationManager:
    def __init__(self, config: ReplicationManagerConfig, db: Postgres, zk: Zookeeper):
        self._config = config
        self._db = db
        self._zk = zk
        self._quorum_unavailable_since: float | None = None

    def reset_quorum_unavailability(self) -> None:
        self._quorum_unavailable_since = None

    def init_zk(self) -> bool:
        if not self._zk.ensure_quorum_path():
            logging.error("Can't create quorum path in ZK")
            return False
        return True

    def should_close(self) -> bool:
        """Close after write quorum stays unavailable for the configured timeout."""
        try:
            if self._db.get_replication_state().mode == 'async' or self._db.probe_write_quorum():
                self.reset_quorum_unavailability()
                return False
        except PostgresConnectionError:
            logging.warning('Cannot check write quorum because PostgreSQL is unavailable', exc_info=True)

        now = time.monotonic()
        if self._quorum_unavailable_since is None:
            self._quorum_unavailable_since = now
        unavailable_for = now - self._quorum_unavailable_since
        logging.info('Write quorum has been unavailable for %.1f of %.1f seconds',
                     unavailable_for, self._config.primary_unavailability_timeout)
        return unavailable_for >= self._config.primary_unavailability_timeout

    def leave_sync_group(self) -> None:
        self._zk.release_if_hold(self._zk.get_host_quorum_path())


def build_replication_manager_config(config: RawConfigParser) -> ReplicationManagerConfig:
    return ReplicationManagerConfig(
        primary_unavailability_timeout=config.getfloat('replica', 'primary_unavailability_timeout'),
    )


def create_replication_manager(config: RawConfigParser, db: Postgres, zk: Zookeeper) -> ReplicationManager:
    return ReplicationManager(build_replication_manager_config(config), db, zk)
