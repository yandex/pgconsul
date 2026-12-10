"""Durability membership reconciliation and the persisted SSN barrier protocol."""

import logging

from . import helpers
from .cluster_state import ClusterState, Operation, WriteConfiguration
from .list_removal_strategy import DelayedListRemovalStrategy
from .pg import Postgres
from .types import DbState
from .zk import Zookeeper


def ssn_for(configuration: WriteConfiguration) -> str:
    if not configuration.replicas:
        return ''
    names = ','.join(sorted(helpers.app_name_from_fqdn(host) for host in configuration.replicas))
    return f'ANY {configuration.write_quorum}({names})'


class DurabilityManager:
    def __init__(self, db: Postgres, zk: Zookeeper, removal_delay: float):
        self.db = db
        self.zk = zk
        self._removal_strategy = DelayedListRemovalStrategy(removal_delay)

    def try_start(self, state: ClusterState, db_state: DbState, *, ssn_mismatch: bool) -> None:
        ha_hosts = self.zk.get_ha_hosts(catch_except=False)
        current = state.possible_write_configurations[0]
        members = self.desired_members(current, db_state, set(ha_hosts or []))
        if members != current.members or ssn_mismatch:
            self.start(state, members)

    def prepare_maintenance(self, state: ClusterState, hostname: str) -> bool:
        if hostname != state.desired_primary:
            return True
        if state.operation.kind == 'durability_transition':
            finished = self.progress(state)
            return finished and not state.possible_write_configurations[-1].replicas
        if state.operation.kind != 'idle':
            # Maintenance pauses failover and switchover, so their configurations stay intact.
            return True
        current = state.possible_write_configurations[0]
        if not current.replicas and self.db.get_fresh_ssn() == '':
            return True
        self.start(state, (hostname,))
        return False

    def desired_members(self, current: WriteConfiguration, db_state: DbState, ha_hosts: set[str]) -> tuple[str, ...]:
        leases = set(self.zk.get_sync_quorum_hosts()) & ha_hosts
        streaming = {
            host for host in ha_hosts
            if any(
                row.application_name == helpers.app_name_from_fqdn(host) and row.state == 'streaming'
                for row in db_state.replics_info or []
            )
        }
        members = set(current.members)
        removable = self._removal_strategy.removable_hosts(current.replicas, leases)

        additions = sorted((leases & streaming) - members)
        if additions:
            return tuple(sorted(members | {additions[0]}))
        return tuple(sorted(members - removable))

    def start(self, state: ClusterState, members: tuple[str, ...]) -> bool:
        if state.operation.kind != 'idle' or len(state.possible_write_configurations) != 1:
            return False
        source = state.possible_write_configurations[0]
        # An SSN repair uses the committed configuration as both source and target.
        target = WriteConfiguration(source.timeline, source.primary, members)
        return self.zk.cas_cluster_state(state, state.evolve(
            operation=Operation('durability_transition', 'in_progress'),
            possible_write_configurations=(source, target),
        ))

    def progress(self, state: ClusterState) -> bool:
        if state.operation != Operation('durability_transition', 'in_progress'):
            return False
        target = state.possible_write_configurations[-1]
        expected_ssn = ssn_for(target)
        if self.db.get_fresh_ssn() != expected_ssn:
            logging.info('Applying target SSN for durability transition: %s', expected_ssn or '(async)')
            self.db.change_replication_type(expected_ssn)
            return False
        if not self.db.write_wal_barrier(state.state_id):
            return False
        return self.zk.cas_cluster_state(state, state.evolve(
            operation=Operation('idle'),
            possible_write_configurations=(target,),
        ))
