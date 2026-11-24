"""
Utility functions for various tasks like switchover, ZK init, etc
"""
# encoding: utf-8

import copy
import json
import logging
import time
from collections.abc import Collection, Iterator, Mapping
from dataclasses import replace

from . import read_config, zk, helpers
from .exceptions import SwitchoverException, FailoverException
from .zk import create_zk, ZookeeperException
from .types import ReplicaInfo, ReplicaInfos, SwitchoverPlan, SwitchoverPrimaryInfo, SwitchoverState


def _matching_switchover_replicas(
    excluded_prefixes: tuple[str, ...],
    ha_hosts: Collection[str],
    quorum: Collection[str] | None,
    replica_infos: ReplicaInfos,
) -> Iterator[tuple[str, ReplicaInfo]]:
    hosts = set(ha_hosts) if quorum is None else set(ha_hosts).intersection(quorum)
    hosts_by_app = {helpers.app_name_from_fqdn(host): host for host in hosts if not host.startswith(excluded_prefixes)}
    for replica in replica_infos:
        host = hosts_by_app.get(replica.application_name or '')
        if host is not None and replica.state == 'streaming' and replica.write_location_diff is not None:
            yield host, replica


def select_switchover_destination(
    excluded_prefixes: tuple[str, ...],
    ha_hosts: Collection[str],
    quorum: Collection[str] | None,
    replica_infos: ReplicaInfos,
    alive_hosts: Collection[str],
    priorities: Mapping[str, int],
) -> str | None:
    """Select a destination from a cluster snapshot. A quorum of None allows hosts outside quorum."""
    candidates = [
        (host, replace(replica, priority=priorities[host]))
        for host, replica in _matching_switchover_replicas(excluded_prefixes, ha_hosts, quorum, replica_infos)
        if host in alive_hosts and host in priorities
    ]
    winner = helpers.get_oldest_replica([replica for _, replica in candidates])
    return next((host for host, replica in candidates if replica.application_name == winner), None)


class Switchover:
    """
    1. Collect coordinates of the systems being switched over
    2. Check if there is already a switchover in progress. If there is,
       signal its state and coordinates in log.
    3. Initiate switchover.
    4. in blocking mode, attach to ZK and wait for changes in state (either fail
    or success.)
    5. If not in progress, initiate. If nonblocking mode is enabled, return.
    """

    def __init__(
        self,
        conf=None,
        primary=None,
        syncrep=None,
        timeline=None,
        new_primary=None,
        timeout=60,
        config_path='/etc/pgconsul.conf',
        from_cli=False,
    ):
        """
        Define configuration of the switchover: if None, then autodetect from
        ZK.
        """
        self.timeout = timeout
        self._log = logging.getLogger('switchover')
        # Might be useful to read from default config in case the class is being
        # called from outside of the CLI utility.
        if conf is None:
            conf = read_config({'config_file': config_path})
        self._conf = conf
        self._primary_unavailability_timeout = conf.getfloat('replica', 'primary_unavailability_timeout')
        lock_contender_name = None
        if from_cli:
            lock_contender_name = helpers.get_cli_lock_contender_name()
        self._zk = create_zk(config=conf, lock_contender_name=lock_contender_name)
        # If primary or syncrep or timeline is provided, use them instead.
        # Autodetect (from ZK) if none.
        self._new_primary = new_primary
        self.primary = primary
        self.syncrep = syncrep
        self.timeline = timeline

    def is_possible(self, excluded_prefixes: tuple[str, ...] = ()):
        """
        Check, whether it's possible to perform switchover now.
        """
        if self.in_progress():
            logging.error('Switchover is already in progress: %s', self.state())
            return False
        if excluded_prefixes:
            self._new_primary = self._select_destination(excluded_prefixes)
            if self._new_primary is None:
                logging.error('No eligible HA replica outside the excluded host prefixes: %s', ', '.join(excluded_prefixes))
                return False
        if self._new_primary is not None:
            is_alive = self._zk.is_host_alive(self._new_primary, self.timeout / 2)
            if not is_alive:
                logging.error('Cannot promote dead host: %s', self._new_primary)
                return False
            is_ha = self._is_ha(self._new_primary)
            if not is_ha:
                logging.error('Cannot promote non ha host: %s', self._new_primary)
                return False
        else:
            replicas_info = self._zk.get_replics_info()
            if replicas_info:
                connected_app_names = {replica.require('application_name') for replica in replicas_info}
                ha_hosts = self._zk.get_ha_hosts()
                replicas = {host: helpers.app_name_from_fqdn(host) for host in ha_hosts}

                for replica, app_name in replicas.items():
                    if self._zk.is_host_alive(replica, 1) and app_name in connected_app_names:
                        # Ok, there is a suitable candidate for switchover
                        return True
            logging.error('Cannot promote because there are no suitable replica for switchover.')
            return False
        return True

    def _select_destination(self, excluded_prefixes: tuple[str, ...]) -> str | None:
        ha_hosts = self._zk.get_ha_replics(self.primary) or set()
        allow_data_loss = self._conf.getboolean('replica', 'allow_potential_data_loss')
        quorum = None if allow_data_loss else self._zk.get_quorum() or []
        replica_infos = self._zk.get_replics_info() or []
        matching_hosts = dict.fromkeys(host for host, _ in _matching_switchover_replicas(excluded_prefixes, ha_hosts, quorum, replica_infos))
        alive_hosts = set()
        priorities = {}
        for host in matching_hosts:
            if self._zk.is_host_alive(host, timeout=1):
                alive_hosts.add(host)
                priority = self._zk.get_host_prio(host)
                if priority is not None:
                    priorities[host] = int(priority)
        return select_switchover_destination(excluded_prefixes, ha_hosts, quorum, replica_infos, alive_hosts, priorities)

    def perform(self, min_replicas=None, block=True, timeout=None):
        """
        Perform the actual switchover.
        """
        ha_group = self._zk.get_alive_hosts(timeout=10)
        if timeout is None:
            timeout = self.timeout
        switch_correct = self._initiate_switchover(
            primary=self._plan.primary, timeline=self._plan.timeline, new_primary=self._new_primary
        )
        if not switch_correct:
            return True
        if not block:
            return True
        limit = timeout
        while True:
            in_progress = self.in_progress(return_true_on_zk_fail=True)
            if not in_progress:
                break
            state = self.state()
            self._log.debug('current switchover status: %s, failover: %s', state.progress, state.failover)
            if limit <= 0:
                raise SwitchoverException(f'timeout exceeded, current status: {in_progress}')
            time.sleep(1)
            limit -= 1
        self._wait_for_primary()
        state = self.state()
        self._log.debug('full state: %s', state)
        self._wait_for_replicas(ha_group, min_replicas)
        if self._conf.getboolean('global', 'quorum_commit'):
            self._wait_for_sync_group(ha_group, min_replicas)
        # We delete all zk states after switchover complete
        self._log.info('switchover finished, zk status "%s"', state.progress)
        result = state.progress is None
        return result

    def in_progress(self, primary=None, timeline=None, return_true_on_zk_fail=False):
        """
        Return True if the cluster is currently in the process of switching
        over; or if return_true_on_zk_fail is True, and we got ZookeeperException.
        """
        try:
            state = self.state(raise_zk_exceptions=return_true_on_zk_fail)
        except ZookeeperException as exc:
            if return_true_on_zk_fail:
                self._log.warning('Failed to get switchover state: %s', exc)
                return True
            raise

        self._log.debug('current switchover state: %s', state.progress)
        # Check if cluster is in process of switching over
        if state.progress in ('failed', None):
            return False
        info = state.info
        if (
            (primary is None or primary == (info.legacy_primary if info is not None else None))
            and (timeline is None or timeline == (info.timeline if info is not None else None))
        ):
            return state.progress
        return False

    def state(self, raise_zk_exceptions=False) -> SwitchoverState:
        """
        Current cluster state.
        if raise_zk_exceptions is true - function will not catch ZookeeperException
        """
        get = self._zk.noexcept_get
        if raise_zk_exceptions:
            get = self._zk.get
        progress = get(self._zk.SWITCHOVER_STATE_PATH)
        info = get(self._zk.SWITCHOVER_PRIMARY_PATH, preproc=json.loads)
        failover = get(self._zk.FAILOVER_STATE_PATH)
        replicas = get(self._zk.REPLICS_INFO_PATH, preproc=json.loads)
        return SwitchoverState(
            progress=progress, info=SwitchoverPrimaryInfo.from_dict(info or {}), failover=failover,
            replicas=[ReplicaInfo.from_dict(replica) for replica in replicas] if replicas else [],
        )

    def plan(self) -> SwitchoverPlan:
        """
        Get switchover plan
        """
        return copy.deepcopy(self._plan)

    def plan_switchover(self):
        """
        Plan switchover based on initial variables and current lock holders.
        Return True if switchover is possible and False - if not
        """
        def check_primary_lock_holder():
            return self._zk.get_current_lock_holder(self._zk.PRIMARY_LOCK_PATH)

        if self.primary is None:
            self.primary = helpers.await_for_value(check_primary_lock_holder, self._primary_unavailability_timeout, "Primary holds the leader lock")
        else:
            self._log.info(f'Use {self.primary} as current primary')

        if self.primary is None:
            self._log.error('Switchover is impossible because no one holds the leader lock.')
            return False

        owners = SwitchoverPlan(
            primary=self.primary,
            timeline=self.timeline or self._zk.noexcept_get(self._zk.TIMELINE_INFO_PATH, preproc=int),
        )
        self._log.debug('lock holders: %s', owners)
        self._plan = owners
        return True

    def reset(self, force=False):
        """
        Reset state and hostname-timeline
        """
        self._log.info('resetting ZK switchover nodes')
        if not force and self.in_progress():
            raise SwitchoverException('attempted to reset state while switchover is in progress')
        self._lock(self._zk.SWITCHOVER_LOCK_PATH)
        if not self._zk.delete(self._zk.SWITCHOVER_CANDIDATE):
            raise SwitchoverException(f'unable to delete node {self._zk.SWITCHOVER_CANDIDATE}')
        if not self._zk.noexcept_write(self._zk.SWITCHOVER_PRIMARY_PATH, '{}', need_lock=False):
            raise SwitchoverException(f'unable to reset node {self._zk.SWITCHOVER_PRIMARY_PATH}')
        if not self._zk.noexcept_write(self._zk.SWITCHOVER_STATE_PATH, 'failed', need_lock=False):
            raise SwitchoverException(f'unable to reset node {self._zk.SWITCHOVER_STATE_PATH}')
        return True

    def _is_ha(self, hostname):
        """
        Checks whether given host is ha replica.
        """
        ha_path = f'{self._zk.MEMBERS_PATH}/{hostname}/ha'
        return self._zk.exists_path(ha_path)

    def _lock(self, node):
        """
        Lock switchover structure in ZK
        """
        if not self._zk.ensure_path(node):
            raise SwitchoverException(f'unable to create switchover node ({node})')
        if not self._zk.try_acquire_lock(lock_type=node, allow_queue=True, timeout=self.timeout):
            raise SwitchoverException(f'unable to lock switchover node ({node})')

    def _initiate_switchover(self, primary: str, timeline: int | None, new_primary: str | None) -> bool:
        """
        Write primary coordinates and 'scheduled' into state node to
        initiate switchover.
        1. Lock the hostname-timeline json node.
        2. Set hostname, timeline and destination.
        3. Set state to 'scheduled'
        """
        if primary == new_primary:
            self._log.info('Host %s already is primary, no need to switch', primary)
            return False
        switchover_task = SwitchoverPrimaryInfo(
            hostname=primary, timeline=timeline, destination=new_primary,
        )
        self._log.info('initiating switchover with %s', switchover_task)
        self._lock(self._zk.SWITCHOVER_LOCK_PATH)
        if not self._zk.write(self._zk.SWITCHOVER_PRIMARY_PATH, switchover_task.to_dict(), preproc=json.dumps, need_lock=False):
            raise SwitchoverException(f'unable to write to {self._zk.SWITCHOVER_PRIMARY_PATH}')
        if not self._zk.write(self._zk.SWITCHOVER_STATE_PATH, 'scheduled', need_lock=False):
            raise SwitchoverException(f'unable to write to {self._zk.SWITCHOVER_STATE_PATH}')
        self._log.debug('state: %s', self.state())
        return True

    def _wait_for_replicas(self, ha_group, min_replicas=None, timeout=None):
        """
        Wait for replicas to appear
        """
        if timeout is None:
            timeout = self.timeout
        if min_replicas is None:
            min_replicas = len(ha_group) - 1
        min_replicas = min(min_replicas, len(ha_group) - 1)
        ha_group_app_names = {helpers.app_name_from_fqdn(host) for host in ha_group}
        self._log.debug('waiting for %d replicas to appear ...', min_replicas)
        for _ in range(timeout):
            time.sleep(1)
            replicas = self.state().replicas
            streaming_ha_replicas = [
                f'{x.require("application_name")}@{x.require("primary_location")}' for x in replicas
                if x.require('state') == 'streaming' and x.require('application_name') in ha_group_app_names
            ]
            self._log.debug('replicas up: %s', (', '.join(streaming_ha_replicas) or 'none'))
            if len(streaming_ha_replicas) >= min_replicas:
                return replicas
        raise SwitchoverException(
            f'expected {min_replicas} replicas to appear within {timeout} secs, got {len(streaming_ha_replicas)}'
        )

    def _wait_for_sync_group(self, ha_group, min_replicas=None, timeout=None):
        """
        Wait until at least min_replicas HA replicas from ha_group hold their quorum member locks.
        """
        if timeout is None:
            timeout = self.timeout
        if min_replicas is None:
            min_replicas = len(ha_group) - 1
        min_replicas = min(min_replicas, len(ha_group) - 1)
        self._log.debug('waiting for %d quorum member ...', min_replicas)
        quorum_holders = []
        for _ in range(timeout):
            time.sleep(1)
            quorum_holders = [
                h
                for h in ha_group
                if self._zk.get_current_lock_holder(self._zk.get_host_quorum_path(h)) is not None
            ]
            self._log.debug('quorum locks held: %s', (', '.join(quorum_holders) or 'none'))
            if len(quorum_holders) >= min_replicas:
                return
        raise SwitchoverException(
            f'expected {min_replicas} quorum member locks within {timeout} secs, got {len(quorum_holders)}'
        )

    def _wait_for_primary(self, timeout=None):
        """
        Wait for primary to hold the lock
        """
        if timeout is None:
            timeout = self.timeout
        if not helpers.await_for(
            lambda: self._zk.get_current_lock_holder(self._zk.PRIMARY_LOCK_PATH) not in (None, self._plan.primary),
            timeout, 'new primary to acquire lock'
        ):
            raise SwitchoverException(f'no one took primary lock in {timeout} secs')


class Failover:
    def __init__(
        self,
        conf=None,
        config_path='/etc/pgsync.conf',
        lock_contender_name=None,
    ):
        """
        Define configuration of the failover: if None, then autodetect from
        ZK.
        """
        self._log = logging.getLogger('failover')
        # Might be useful to read from default config in case the class is being
        # called from outside the CLI utility.
        if conf is None:
            conf = read_config({'config_file': config_path})
        self._conf = conf
        self._zk = create_zk(config=conf, lock_contender_name=lock_contender_name)

    def reset(self):
        """
        Reset state and hostname-timeline
        """
        self._log.info('resetting ZK failover nodes')
        if not self._zk.delete(self._zk.FAILOVER_STATE_PATH):
            raise FailoverException(f'unable to reset node {self._zk.FAILOVER_STATE_PATH}')
        return True
