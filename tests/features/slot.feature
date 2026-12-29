Feature: Replication slots

    @slots
    Scenario: Slots created on promoted replica
        Given a "pgconsul" container common config
        """
            pgconsul.conf:
                global:
                    priority: 0
                    use_replication_slots: 'yes'
                    quorum_commit: 'yes'
                    drop_slot_countdown: 10
                primary:
                    change_replication_type: 'yes'
                    primary_switch_checks: 1
                replica:
                    primary_unavailability_timeout: 1
                    primary_switch_checks: 1
                    min_failover_timeout: 1
                    primary_unavailability_timeout: 2
                commands:
                    generate_recovery_conf: /usr/local/bin/gen_rec_conf_with_slot.sh %m %p
        """
        Given a following cluster with "zookeeper" with replication slots
        """
            postgresql1:
                role: primary
            postgresql2:
                role: replica
                config:
                    pgconsul.conf:
                        global:
                            priority: 2
            postgresql3:
                role: replica
                config:
                    pgconsul.conf:
                        global:
                            priority: 1
        """
        Then container "postgresql2" is in quorum group
        And container "postgresql3" is in quorum group
        Then container "postgresql1" has following replication slots
        """
          - slot_name: pgconsul_postgresql2_1_pgconsul_pgconsul_net
            slot_type: physical
          - slot_name: pgconsul_postgresql3_1_pgconsul_pgconsul_net
            slot_type: physical
        """
        Then container "postgresql2" has following replication slots
        """
        """
        Then container "postgresql3" has following replication slots
        """
        """
        When we stop container "postgresql1"
        Then we remember which of "postgresql2,postgresql3" became primary as "new_primary" and the other as "new_replica"
        Then container "new_primary" has following replication slots
        """
          - slot_name: pgconsul_postgresql1_1_pgconsul_pgconsul_net
            slot_type: physical
          - slot_name: pgconsul_new_replica_1_pgconsul_pgconsul_net
            slot_type: physical
        """
