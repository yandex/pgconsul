Feature: Check disable sync replication

    Scenario Outline: Disable synchronous replication when all HA replicas stop streaming and restore it when they return
        Given a "pgconsul" container common config:
        """
            pgconsul.conf:
                global:
                    priority: 0
                    use_replication_slots: yes
                primary:
                    change_replication_type: 'yes'
                    primary_switch_checks: 1
                replica:
                    primary_unavailability_timeout: 1
                    primary_switch_checks: 1
                    min_failover_timeout: 1
                    primary_unavailability_timeout: 2
        """
        Given a following cluster:
        """
            postgresql1:
            postgresql2:
                pgconsul.conf:
                    global:
                        priority: 1
            postgresql3:
                pgconsul.conf:
                    global:
                        priority: 2
        """
        Then zookeeper "zookeeper1" has holder "pgconsul_postgresql1_1.pgconsul_pgconsul_net" for lock "/pgconsul/postgresql/leader"
        Then container "postgresql3" is in quorum group
        Then container "postgresql2" is streaming from container "postgresql1"
        And container "postgresql3" is streaming from container "postgresql1"
        Then container "postgresql1" replication state is "sync"
        When we <destroy> container "postgresql3"
        And  we <destroy> container "postgresql2"
        Then container "postgresql1" is primary
        Then postgresql in container "postgresql1" has empty option "synchronous_standby_names"
        When we <repair> container "postgresql3"
        When we <repair> container "postgresql2"
        Then container "postgresql3" is a replica of container "postgresql1"
        Then container "postgresql2" is a replica of container "postgresql1"
        Then container "postgresql3" is in quorum group
        Then container "postgresql2" is streaming from container "postgresql1"
        And container "postgresql3" is streaming from container "postgresql1"
        Then container "postgresql1" replication state is "sync"

    Examples: <destroy>/<repair>
        |          destroy        |       repair       |
        |           stop          |        start       |
        | disconnect from network | connect to network |
