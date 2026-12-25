### Configuration

Pay special attention to the following:

1. You can set up the `change_replication_type` and `change_replication_metric` parameters so that pgconsul does not change the replication type at all. Or, in the event of issues, it only degrades to asynchronous replication at daytime, while always performs synchronous replication at nighttime and weekends when the load is lower.

2. The `allow_potential_data_loss` parameter assumes switching the primary even if none of the replicas is synchronous (i.e., with data loss). In this case, the replica with the older xlog position becomes a new primary.

#### Sample configuration with a description

```ini
[global]
# Username the daemon will run under.
daemon_user = postgres

# Log file path. If the path is relative, the parent directory will be working_dir (below)
log_file = /var/log/pgconsul/pgconsul.log

# Startup without going to background mode
foreground = no

# Log details. Possible values: debug, info, warning, error, and critical.
log_level = debug

# Path to the pid file.
pid_file = /var/run/pgconsul/pgconsul.pid

# Daemon working directory (cwd)
working_dir = /tmp

# Local PG instance connection string.
local_conn_string = dbname=postgres user=postgres connect_timeout=1

# Additional parameters in case of connecting to the primary.
# Used to invoke pg_rewind.
append_rewind_conn_string = port=5432 dbname=postgres user=xxx password=xxx connect_timeout=10 sslmode=verify-full

# Connection string used to verify if PG is available.
append_primary_conn_string = port=6432 dbname=postgres user=xxx password=xxx connect_timeout=1 sslmode=verify-full

# Timeout in seconds between main loop iterations (see above).
iteration_timeout = 1

# Zookeeper connection string
zk_hosts = zk02d.some.net:2181,zk02e.some.net:2181,zk02g.some.net:2181

# Zookeeper session timeout
zk_session_timeout = 10

# Optional timeout for trying each Zookeeper host at CLI startup. Defaults to
# zk_session_timeout divided by the number of configured hosts.
# zk_cli_connect_timeout = 3.33

# Path to the directory with executable files from the PG delivery kit (pg_rewind, pg_controldata, pg_ctl)
bin_path = /usr/lib/postgresql/9.6/bin

# Whether to use replication_slots if the roles change
use_replication_slots = yes

# Command to generate the recovery.conf file. The following arguments are passed to the command:
# # %m is the primary hostname
# # %p is the full path to the recovery.conf file
generate_recovery_conf = /usr/local/yandex/populate_recovery_conf.py -s -r -p %p %m

# After this many failed pg_rewind attempts, pgconsul requests a rebuild via
# .pgconsul_rewind_fail.flag in working_dir. Only the presence of the file matters.
# The rebuild script clears the host's rewind operation in ZooKeeper and removes
# the flag so pgconsul can resume normal iterations.
max_rewind_retries = 3

# Whether connection pooler is used as a standalone instance
standalone_pooler = yes

# Address at which the connection pooler check is running if standalone_pooler = yes
pooler_addr = localhost

# Port at which the connection pooler check is running if standalone_pooler = yes
pooler_port = 6432

# Timeout of the connection pooler check at address:port in seconds
pooler_conn_timeout = 1

# Async logging configuration
# Maximum number of log records in queue before dropping new ones
async_log_queue_size = 5000

# Seconds to wait after the first connection timeout before acting on a
# running-but-unresponsive PostgreSQL process. Set to 0 to act immediately.
# Negative values are treated as 0.
pg_conn_failure_grace_period = 10

# Optional welcome message to display on pgconsul startup
# If empty, no message is displayed
welcome_message =

# Number of WAL files to upload before promoting a replica to primary.
wals_to_upload = 20

[primary]
# Whether to change the replication type to synchronous (or asynchronous)
# Only done if there is a lock in ZK.
change_replication_type = yes

# Criterion for changing the replication type:
# 'count' means that replication becomes asynchronous if all replicas are down
#           and synchronous if at least one replica is available.
# 'load' means that replication becomes asynchronous if the number of sessions exceeds overload_sessions_ratio.
#           If this parameter returns to the normal value, replication becomes synchronous again.
# 'time' indicates that the replication type will only change at the specified time. Requires that the count or load is present (see above)
change_replication_metric = count,load,time

# Session number threshold (including inactive ones), after reaching which the replication type should be changed (if the respective argument is set above)
overload_sessions_ratio = 75

# Schedule for disabling synchronous replication: if the current time falls within the set interval, pgconsul may disable synchronous replication.
# In the example below, the weekday change hours are specified and weekend ones are set to "never".
weekday_change_hours = 10-22
weekend_change_hours = 0-0

# Delay in seconds before removing a replica from quorum after it loses the quorum lock in ZooKeeper.
# Values: 0 (immediate removal, default), 1-120 (delayed removal).
# Recommended: 30-60 seconds for protection against transient network issues.
# Note: In a 2-node cluster, this may cause write downtime up to the configured value if a replica actually fails.
quorum_removal_delay = 0

[replica]
# Number of checks after which a synchronous replica becomes the primary.
failover_checks = 3

# Whether to start connection pooler on the replica if no anomalies are detected.
start_pooler = yes

# Interval (sec) during which new failover attempts are not allowed. The counter is started after the last failover.
min_failover_timeout = 3600

# Allow a failover if a cluster has no synchronous replicas.
allow_potential_data_loss = no

# Seconds without progress in WAL replay, startup or archive restore.
# Monitor archive requests after half this interval. Confirmed divergence triggers rewind immediately.
# At timeout, a replica with SQL available and matching history needs a rebuild only if the source is ahead.
# Without SQL, try pg_rewind first and give startup a fresh interval before requesting a rebuild.
# If no postmaster appears after rewind, retry pg_start every min(recovery_timeout, 60) seconds.
# Failed service commands alone do not trigger a rebuild.
recovery_timeout = 60

# Number of primary availability check retries via the PG protocol before a failover is run.
# Relevant if there is no connectivity between ZK and the current primary.
dead_primary_checks = 86400

[debug]
# Test injection: before committing the switchover WAL barrier, wait up to
# 120 seconds for this file to appear. Empty by default.
debug_wal_barrier_wait_file =

[commands]
# Keep all PostgreSQL lifecycle commands under the same service manager.
# The daemon runs pg_start and pg_stop_nowait in the background.
# The manual restart command waits for pg_stop and pg_start to finish.
pg_start = sudo systemctl start postgresql-10
pg_stop = sudo systemctl stop postgresql-10
# With %w in pg_stop, both stop commands are derived from it using -w and -W.
pg_stop_nowait = sudo systemctl stop --no-block postgresql-10
```
