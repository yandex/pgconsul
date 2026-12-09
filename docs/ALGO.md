# PgConsul's algorithm of operation

`cluster_state` in ZooKeeper records the desired primary, the current operation, and the possible write configurations. A write configuration identifies the primary, WAL timeline, and members used to calculate the write quorum. PgConsul updates the cluster state by comparing its ZooKeeper version before writing a new revision. See [ADR-0005](../adr/ADR-0005-cluster-state-and-primary-authority.md).

## Iteration

1. Read the status of local PostgreSQL and ZooKeeper.
2. Refresh the host's alive lock and publish its observed `synchronous_standby_names`. Then handle maintenance and skip the rest of the iteration while maintenance is active.
3. If PostgreSQL is down, use the same recovery handler for HA hosts and cascading replicas. The handler waits for PostgreSQL to reach a terminal state and for any applicable connection grace period, then starts the desired primary. During failover voting other hosts wait. During promotion they wait until the target is reachable as primary before rejoining it.
4. An HA primary initializes missing or uninitialized cluster state. Otherwise, check primary authority, refresh quorum membership, and publish host state before handling failover, switchover, or a durability transition. A cluster-state CAS attempt ends the step so the next iteration can read fresh state. During switchover promotion, replicas still turn to the target while it waits for its write quorum. In idle, the primary checks SSN and reconciles the pooler before starting a new operation.
5. A host configured with `stream_from` waits for an initialized cluster state before following its upstream or falling back to the desired primary. If PostgreSQL is still running as the desired primary on that host, PgConsul starts failover before switching to cascading replication.

When a host loses its ZooKeeper connection, PgConsul applies the connection-loss policy for its local role and retries the connection. For a synchronous primary outside maintenance, the policy checks whether a fresh WAL transaction can still commit with the configured standbys.

Enabling maintenance advances the ZooKeeper version of cluster state. A durability change, failover, or switchover based on an earlier version then loses its compare-and-set. With `sync_replication_in_maintenance = no`, the current primary can finish a recorded durability transition and apply a primary-only write configuration during maintenance.

## Changes to the cluster

- **Durability membership.** The primary uses the replicas' quorum membership locks and observed streaming state to decide when to change membership. It records both possible configurations, applies the target `synchronous_standby_names`, and confirms a WAL barrier before retaining only the target. See [ADR-0006](../adr/ADR-0006-safe-durability-membership-change.md).
- **Failover.** Replicas establish that the primary is unreachable, vote with their durable WAL positions, and promote the selected replica. See [Failover](FAILOVER.md) and [ADR-0007](../adr/ADR-0007-safe-failover.md).
- **Switchover.** The primary prepares a live replica and hands it authority through `cluster_state`. See [Switchover](SWITCHOVER.md) and [ADR-0008](../adr/ADR-0008-safe-switchover.md).
