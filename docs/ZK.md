## Basic entries in ZK

* `CLUSTER_STATE_PATH` = `cluster_state`
Contains the desired primary, the current operation, the possible write configurations, and maintenance status. Each configuration records its own WAL timeline. During promotion, the last configuration can contain the predicted timeline until the protocol records the actual one.

* `HOST_REPLICS_INFO_PATH` = `all_hosts/%fqdn%/replics_info`
Contains a snapshot of `pg_stat_replication` on that host. The CLI displays the desired primary's snapshot. When a replica follows the desired primary or waits to reconnect, pgconsul checks that the expected source lists the replica as `streaming` and that the local WAL receiver is streaming from that source.

* `HOST_PRIMARY_RO_HEALTHCHECK_PATH` = `all_hosts/%fqdn%/primary_ro_healthcheck`
Contains the replica's latest read-only check of the desired primary, its cluster state ID, `checked_at`, and `unreachable_since` (null after a successful check). Failover v1 counts only fresh reports for the current state whose checks have failed continuously for `primary_unavailability_timeout`, and starts when they form a read quorum for every possible write configuration.

* `FAILOVER_VOTE_PATH` = `election_vote/%fqdn%`
Contains the replica's failover vote, including its cluster state ID, WAL timeline, and durable WAL position.

* `FAILOVER_PARTICIPANT_PATH` = `failover_participant/%fqdn%`
Contains the failover target's promotion timeline and WAL barrier result for a cluster state ID.

* `SWITCHOVER_REQUEST_PATH` = `switchover_request`
Contains the request ID, status, timeout, and optional source and target. The CLI creates the request against the ZooKeeper version of `cluster_state`. The daemon records its status and uses the operation in `cluster_state` to coordinate the handoff.

### Maintenance and upgrade

`pgconsul-util maintenance` updates `cluster_state.maintenance_ts` with a compare-and-set. The value is the start timestamp during maintenance and null when maintenance is disabled. The command completes when ZooKeeper accepts the update. Each daemon observes the flag on its next iteration. PostgreSQL commands already in progress can still finish.

During upgrade, a daemon reads the legacy `/maintenance` and `/maintenance/ts` only if the `cluster_state` node does not exist. While legacy maintenance is enabled, it refreshes the alive lock and publishes observed SSN, then skips the ordinary iteration. After legacy maintenance is disabled, the primary initializes cluster state as usual. In an existing cluster state, a missing `maintenance_ts` is read as null. Use the upgraded daemon and CLI together when switching to the new protocol.

`reset-all` replaces cluster state with `uninitialized` and marks any active switchover request as failed in a single ZooKeeper transaction. The command can be run from any host with ZooKeeper access. Other ZooKeeper data remains available. PostgreSQL commands already in progress can still finish.

## Basic locks in ZK

* `HOST_ALIVE_LOCK_PATH` = `alive/%fqdn%`
It is held by each host if the local Postgres is alive. It is used in various places to get a list of live (but not necessarily replicating) hosts.

* `QUORUM_MEMBER_LOCK_PATH` = `quorum/members/%fqdn%`
An HA replica following the desired primary holds this lock. The durability manager uses the lock to select members for write configurations.

* `FAILOVER_MANAGER_LOCK_PATH` = `failover_manager`
The holder coordinates a failover and advances its operation in `cluster_state`.

* `PRIMARY_SWITCH_LOCK_PATH` = `remaster`
This lock is taken by the replica (or former primary) when switching to a new primary. The lock is taken for the duration of the switch, so that no more than 1 replica is switched at a time.

## Two-layer architecture

The ZooKeeper integration is split into two layers:

### Transport layer — `ZkClient` (`src/zk_client.py`)

Wraps `KazooClient` and provides raw data operations with path-prefix support.
All methods raise **domain exceptions** instead of raw Kazoo exceptions:

| Exception | Meaning |
|-----------|---------|
| `ZkClientError` | General ZK connection or command error |
| `ZkNoNodeError` | Node does not exist (subclass of `ZkClientError`) |
| `ZkSessionExpiredError` | ZK session expired (subclass of `ZkClientError`) |
| `ZkLockTimeout` | Lock acquire timed out |
| `ZkConnectionClosedError` | Connection was explicitly closed |

`ZkClient` handles reconnection with exponential backoff and jitter via `reconnect()`.
The layer above clears stale locks and acquires them as needed after reconnection.

### Business layer — `Zookeeper` (`src/zk.py`)

Wraps `ZkClient` and provides domain-oriented methods.

**Error-handling contract:**

* `get()` — raises `ZookeeperException` on ZK errors (callers decide whether to propagate or swallow).
* `noexcept_get()` — swallows all exceptions, returns `None`.
* `write()` — raises `ZookeeperException` on ZK errors.
* `noexcept_write()` — swallows all exceptions, returns `False`.
* `delete()` — catches `ZkClientError`, logs it, returns `False`; returns `True` on success or when node is absent.
* `delete_*()` methods — delegate to `delete()` and therefore always return `bool` (never raise `ZkClientError`).
* High-level `write_*()` methods — catch `Exception`, log it, return `False`.

This means callers of `Zookeeper` methods **never receive raw Kazoo or `ZkClientError` exceptions** — all errors are either converted to `ZookeeperException` (for `get`/`write`) or absorbed and logged (for `noexcept_*` and `delete`/`write_*` variants).
