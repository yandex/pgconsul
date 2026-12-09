#!/bin/bash
set -ex

# Kept outside PGDATA so that rewind/resetup wiping the data dir does not
# make the container look freshly created again.
FIRST_BOOT_FLAG=/var/lib/postgresql/.entrypoint_done

# Replicas: generate the initial recovery.conf so postgres starts connected
# to the primary on first boot (pgconsul regenerates it afterwards).
if [ ! -e "$FIRST_BOOT_FLAG" ]; then
    if [ "$(hostname)" != "pgconsul_postgresql1_1" ]; then
        sudo -u postgres /usr/local/bin/gen_rec_conf.sh pgconsul_postgresql1_1.pgconsul_pgconsul_net \
            /var/lib/postgresql/data/conf.d/recovery.conf
    fi
    touch "$FIRST_BOOT_FLAG"
fi

exec /usr/local/bin/supervisord -c /etc/supervisor/supervisord.conf
