#!/bin/sh
# Generate recovery.conf for a replica. Parses use_replication_slots from
# /etc/pgconsul.conf to decide whether to include primary_slot_name.
set -e

nm=$(hostname -f | sed -e 's/\./_/g' -e 's/\-/_/g')
PGDATA=/var/lib/postgresql/data

use_slots=$(awk -F'=' '/^[[:space:]]*use_replication_slots/ {gsub(/[[:space:]]/, "", $2); print $2}' /etc/pgconsul.conf)

if [ "$use_slots" = "yes" ]; then
    echo "recovery_target_timeline = 'latest'\nprimary_conninfo = 'host=$1 user=repl application_name=$nm options=''-c wal_sender_timeout=30000'''\nprimary_slot_name = '$nm'" > $2
else
    echo "recovery_target_timeline = 'latest'\nprimary_conninfo = 'host=$1 user=repl application_name=$nm options=''-c wal_sender_timeout=30000'''" > $2
fi

touch ${PGDATA}/standby.signal
