# PgConsul's algorithm of operation

Further in the text, the terms primary and replica refer to PgConsul processes running on hosts with a Postgres primary and, accordingly, a replica.

## General work scenario

PgConsul performs the main work in a loop by calling the 'run_iteration` function.
At the beginning of the iteration, PgConsul takes the following steps:

* determines the current `role` of the Postgres instance on its host
* loads the cluster status from the database (`db_state')
* loads the cluster state from ZK (`zk_state')
* captures `alive_lock` in ZK for its host (`_zk_alive_refresh')
* checks the `maintenance` status

Next, depending on the current Postgres role and settings, one of the functions is performed:

* `primary_iter` handles every primary, including a primary with no HA replicas
* `replica_iter` handles both HA and cascading replicas
* `dead_iter` - failed to get the current role, usually if Postgres is not available

### The primary's work scenario (`primary_iter')

#### Capturing the `leader_lock`

In a normally running cluster, the primary must hold the `leader_lock'.

Therefore, first of all, PgConsul finds out whether it is necessary to release the lock (and return as a replica), this may be the case:

* the primary should become a cascading replica (`stream_from` appeared in the settings)
* the primary tried to make a `rewind` and failed (it's strange that it's in `primary_iter')
* another host is already being promoted (`current_promoting_host` is set to ZK)

Either capture the lock if no one is holding it and the Postgres timeline matches the one recorded in ZK, or if there is no more recent primary. This may be the case, for example, with PgConsul reconnections/restarts.

Captures the `leader_lock', if this fails, it returns to the cluster as a replica.

Creates/deletes the necessary replication slots (is it strange that it's so early?).

Saves the current state of `db_state` to ZK (there will be `zk_state` on the trace. iterations)

Handles an incomplete failover/switchover: if the current host was supposed to become the primary, it simply cleans the data in ZK, otherwise it returns as a replica to the cluster.

#### Fixing problems

By this point, it is clear that the current host is the legitimate primary.
Therefore, PgConsul fixes the remaining problems, bringing the cluster to the "correct" state for this primary.

Starts the Pooler if it is not running.

Enables WAL archiving if it has been disabled.

#### Changing the replication type

When `change_replication_type` is enabled, the primary checks which HA replicas have `state = 'streaming'` in `pg_stat_replication`. It matches replicas by `application_name` and uses the ZooKeeper alive locks to filter the HA list. If the alive check fails, it uses the configured HA list.

* If at least one HA replica is streaming, the primary resets the timer and requests synchronous replication. The quorum locks and `quorum_removal_delay` determine the hosts in `synchronous_standby_names`.
* If no HA replica is streaming, the primary waits `before_async_unavailability_timeout` seconds before switching to asynchronous replication.

#### Checking the need for switchover

Checks that the scheduled switch flag has been set in ZK and makes a switchover (`_do_primary_switchover`)

### Replica iteration (`replica_iter`)

Both HA and cascading replicas publish their HA membership, WAL receiver status and downstream replication statistics in ZooKeeper.
Cascading replicas then proceed directly to `HostRecovery.tick()`, skipping elections.

HA replicas handle switchover and failover first. During switchover, side replicas follow the candidate.
If there is no leader outside a switchover, HA replicas try to initiate failover and skip recovery for this iteration.

Outside a switchover, an HA replica leaves the sync group if it cannot confirm streaming from the leader.
This keeps a lagging replica from becoming the only election candidate in a two-host cluster.

`HostRecovery.tick()` selects the replication source and advances recovery one step.
Once both sender and receiver confirm streaming, the replica can open the pooler and manage downstream slots.
HA replicas rejoin the sync group outside a switchover.

### Recovering a stopped PostgreSQL instance (`dead_iter`)

PgConsul stops the pooler, leaves the quorum and releases the leader lock if held.

If there is no other leader and this host was the primary, PgConsul reads the local checkpoint timeline before restarting PostgreSQL. It defers startup if the timeline is unavailable or differs from the timeline recorded in ZooKeeper. This check also applies to a primary without HA replicas.
