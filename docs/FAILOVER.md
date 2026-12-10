# Failover

Failover elects a new primary when the existing primary is unavailable. The current v1 algorithm starts from write configurations that share one WAL timeline.

1. Eligible replicas publish read-only checks for the desired primary and the current cluster state revision. Automatic failover requires the primary's availability timestamp to have expired and a read quorum in each possible write configuration to report sustained unreachability.
2. The failover manager records the electorate and deadline in `cluster_state`. Each voting replica requests an archive-restore fence and stops its WAL receiver before measuring its durable WAL position and publishing its vote for that revision.
3. When each configuration has a read quorum of valid votes, the manager selects the replica with the greatest durable WAL position. It assigns that replica as the desired primary and adds its proposed write configuration.
4. The selected replica promotes and reports its actual timeline. The manager retains its write configuration and returns to idle after the replica confirms a WAL barrier.

See [ADR-0007](../adr/ADR-0007-safe-failover.md) for the election protocol and [ADR-0009](../adr/ADR-0009-failover-probe.md) for the read-only health checks.
