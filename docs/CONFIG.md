### Configuration

Pay special attention to the following:

1. With `change_replication_type = yes`, the primary switches to asynchronous replication if no HA replica streams WAL for `before_async_unavailability_timeout` seconds. Set `change_replication_type = no` to disable automatic switching.

2. Install the `lwaldump` extension on every host. Failover uses `public.lwaldump()` to read the local WAL position and requires votes from a majority of the last recorded synchronous quorum. If the quorum is empty, automatic failover is unavailable.

3. A blocking switchover waits for the required HA replicas to resume streaming and hold their quorum member locks. The former `quorum_commit` setting is ignored.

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
# .pgconsul_rewind_fail.flag in working_dir. Stalled WAL replay can also
# trigger a rebuild without pg_rewind. Only the presence of the file matters.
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

# Seconds to wait after the last HA replica stops streaming before switching to async.
# The timer resets when any HA replica resumes streaming. Set to 0 to switch immediately.
before_async_unavailability_timeout = 15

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

# Seconds without progress in WAL replay, startup or archive restore.
# Confirmed divergence triggers an immediate rewind. If it persists after rewind, request a rebuild immediately.
# At timeout, a replica with SQL available and matching history needs a rebuild only if the source is ahead.
# Without SQL, try pg_rewind first and give startup a fresh interval before requesting a rebuild.
# If no postmaster appears after rewind, retry pg_start every min(recovery_timeout, 60) seconds.
# Failed service commands alone do not trigger a rebuild.
recovery_timeout = 60

# Optional path to the last WAL segment requested from the archive.
# Set it to the same path as WALG_DAEMON_WAL_FETCH_STATUS_FILE on the local WAL-G daemon.
# For example, /run/wal-g/wal-fetch.status. The pgconsul user must be able to read it.
# WAL-G writes the segment name and request count, e.g. 00000001000000000000007C 3.
# Only a change of segment resets the timeout. Retries of the same WAL do not.
# Leave empty to track progress using WAL replay and the startup process alone.
restore_status_file =

# Number of primary availability check retries via the PG protocol before a failover is run.
# Relevant if there is no connectivity between ZK and the current primary.
dead_primary_checks = 86400

[debug]
# Test injection: before committing the switchover WAL barrier, wait up to
# 120 seconds for this file to appear. Empty by default.
debug_wal_barrier_wait_file =

[commands]
# Keep all PostgreSQL lifecycle commands under the same service manager.
pg_start = sudo systemctl start postgresql-10
pg_stop = sudo systemctl stop postgresql-10
# During switchover, pgconsul runs pg_stop_nowait before releasing the leader lock
# and pg_stop afterwards to wait for shutdown.
# With %w in pg_stop, both stop commands are derived from it using -w and -W.
pg_stop_nowait = sudo systemctl stop --no-block postgresql-10
```
