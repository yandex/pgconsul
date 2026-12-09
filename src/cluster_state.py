"""Persistent cluster authority shared by durability, failover and switchover."""

import json
from dataclasses import dataclass, field, replace
from typing import Any
from uuid import uuid4


@dataclass(frozen=True)
class WriteConfiguration:
    timeline: int
    primary: str
    members: tuple[str, ...]

    def __post_init__(self) -> None:
        if self.timeline < 1 or not self.primary or self.primary not in self.members or tuple(sorted(set(self.members))) != self.members:
            raise ValueError('Invalid write configuration')

    @property
    def replicas(self) -> tuple[str, ...]:
        return tuple(host for host in self.members if host != self.primary)

    @property
    def write_quorum(self) -> int:
        return len(self.replicas) // 2 + len(self.replicas) % 2

    @property
    def read_quorum(self) -> int:
        return len(self.replicas) - self.write_quorum + 1

    def to_dict(self) -> dict[str, Any]:
        return {'timeline': self.timeline, 'primary': self.primary, 'members': list(self.members)}

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> 'WriteConfiguration':
        return cls(timeline=int(data['timeline']), primary=data['primary'], members=tuple(data['members']))


@dataclass(frozen=True)
class Operation:
    kind: str
    phase: str | None = None
    previous_primary: str = ''
    electorate: tuple[str, ...] = ()
    deadline: float = 0.0
    request_id: str = ''
    source: str = ''
    target: str = ''
    original_members: tuple[str, ...] = ()

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> 'Operation':
        kind = data['type']
        phase = data.get('phase')
        if kind == 'failover':
            if phase == 'voting' and not all(key in data for key in ('previous_primary', 'electorate', 'deadline')):
                raise ValueError('Incomplete failover vote')
            return cls(
                kind, phase, previous_primary=data.get('previous_primary', ''),
                electorate=tuple(data.get('electorate', ())), deadline=float(data.get('deadline', 0.0)),
                request_id=data.get('request_id', ''),
            )
        if kind == 'switchover':
            if not all(key in data for key in ('request_id', 'source', 'target', 'original_members', 'deadline')):
                raise ValueError('Incomplete switchover')
            return cls(
                kind, phase, request_id=data['request_id'], source=data['source'], target=data['target'],
                original_members=tuple(data['original_members']), deadline=float(data['deadline']),
            )
        return cls(kind, phase)

    def to_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {'type': self.kind, 'phase': self.phase}
        if self.kind == 'failover':
            data.update(
                previous_primary=self.previous_primary,
                electorate=list(self.electorate), deadline=self.deadline, request_id=self.request_id,
            )
        elif self.kind == 'switchover':
            data.update(
                request_id=self.request_id, source=self.source, target=self.target,
                original_members=list(self.original_members), deadline=self.deadline,
            )
        return data


@dataclass(frozen=True)
class ClusterState:
    state_id: str
    desired_primary: str | None
    operation: Operation
    possible_write_configurations: tuple[WriteConfiguration, ...]
    next_failover_after: float = 0.0
    version: int | None = field(default=None, compare=False, repr=False)
    maintenance_ts: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.state_id, str) or not self.state_id or not isinstance(self.operation, Operation):
            raise ValueError('Invalid cluster state revision')
        if self.maintenance_ts is not None and not isinstance(self.maintenance_ts, str):
            raise ValueError('Invalid maintenance timestamp')
        kind = self.operation.kind
        phase = self.operation.phase
        if kind == 'uninitialized':
            if self.desired_primary is not None or self.possible_write_configurations or phase is not None:
                raise ValueError('Invalid uninitialized cluster state')
            return
        if not self.possible_write_configurations:
            raise ValueError('Cluster state has no write configurations')
        if kind not in ('idle', 'durability_transition', 'failover', 'switchover'):
            raise ValueError('Unknown cluster operation')
        if kind == 'idle':
            if (
                len(self.possible_write_configurations) != 1
                or phase is not None
                or self.possible_write_configurations[-1].primary != self.desired_primary
            ):
                raise ValueError('Invalid idle cluster state')
        elif kind == 'durability_transition':
            if (
                phase != 'in_progress'
                or len(self.possible_write_configurations) != 2
                or any(config.primary != self.desired_primary for config in self.possible_write_configurations)
            ):
                raise ValueError('Invalid durability transition')
        elif kind == 'failover':
            if phase == 'promoting' and self.possible_write_configurations[-1].primary != self.desired_primary:
                raise ValueError('Promotion target differs from desired primary')
            if phase not in ('voting', 'promoting'):
                raise ValueError('Invalid failover phase')
            if phase == 'promoting' and len(self.possible_write_configurations) < 2:
                raise ValueError('Failover target is missing its source')
            if not self.operation.previous_primary:
                raise ValueError('Incomplete failover vote')
        elif kind == 'switchover':
            if phase == 'promoting' and self.possible_write_configurations[-1].primary != self.desired_primary:
                raise ValueError('Promotion target differs from desired primary')
            if phase not in ('tuning_ssn', 'promoting'):
                raise ValueError('Invalid switchover phase')
            if len(self.possible_write_configurations) not in (1, 2) or (phase == 'promoting' and len(self.possible_write_configurations) != 2):
                raise ValueError('Invalid switchover configurations')
            if not self.operation.request_id or not self.operation.source or not self.operation.target:
                raise ValueError('Incomplete switchover')

    @classmethod
    def initial(cls, primary: str, timeline: int, members: set[str]) -> 'ClusterState':
        config = WriteConfiguration(timeline, primary, tuple(sorted(members | {primary})))
        return cls(str(uuid4()), primary, Operation('idle'), (config,))

    @classmethod
    def uninitialized(cls, maintenance_ts: str | None = None) -> 'ClusterState':
        return cls(str(uuid4()), None, Operation('uninitialized'), (), maintenance_ts=maintenance_ts)

    @property
    def initialized(self) -> bool:
        return self.operation.kind != 'uninitialized'

    @classmethod
    def from_json(cls, data: str, version: int) -> 'ClusterState':
        parsed = json.loads(data)
        return cls(
            state_id=parsed['state_id'],
            desired_primary=parsed['desired_primary'],
            operation=Operation.from_dict(parsed['operation']),
            possible_write_configurations=tuple(
                WriteConfiguration.from_dict(item) for item in parsed['possible_write_configurations']
            ),
            next_failover_after=float(parsed.get('next_failover_after', 0)),
            version=version,
            maintenance_ts=parsed.get('maintenance_ts'),
        )

    def to_json(self) -> str:
        return json.dumps({
            'state_id': self.state_id,
            'desired_primary': self.desired_primary,
            'operation': self.operation.to_dict(),
            'possible_write_configurations': [config.to_dict() for config in self.possible_write_configurations],
            'next_failover_after': self.next_failover_after,
            'maintenance_ts': self.maintenance_ts,
        }, sort_keys=True)

    def evolve(self, **changes: Any) -> 'ClusterState':
        return replace(self, state_id=str(uuid4()), **changes)
