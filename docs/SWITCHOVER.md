# Switchover

Switchover is a planned handoff to a standby. Run `pgconsul-util switchover` to let the primary select an eligible standby, or add `--destination <fqdn>` to request a specific one. Use `--block` to wait for the outcome.

1. The CLI writes `switchover_request` to ZooKeeper. The current primary selects a live streaming member of its write configuration and checks its replay lag.
2. The source records the operation in `cluster_state`, configures the target as its synchronous standby for the handoff, and confirms a WAL barrier.
3. The source records the next write configuration and assigns the target as the desired primary. Replicas follow the target while the former primary retires.
4. The target promotes once its write quorum is ready, records the actual timeline, and confirms a WAL barrier. The cluster then retains only the target write configuration and returns to idle.

See [ADR-0008](../adr/ADR-0008-safe-switchover.md) for phase transitions and recovery behavior.
