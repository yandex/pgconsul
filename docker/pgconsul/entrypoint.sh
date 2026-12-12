#!/bin/bash
set -ex

# Replicas: generate the initial recovery.conf so postgres starts connected
# to the primary on first boot (pgconsul regenerates it afterwards).
if [ "$(hostname)" != "pgconsul_postgresql1_1" ]; then
    sudo -u postgres /usr/local/bin/gen_rec_conf.sh pgconsul_postgresql1_1.pgconsul_pgconsul_net \
        /var/lib/postgresql/data/conf.d/recovery.conf
fi

exec /usr/local/bin/supervisord -c /etc/supervisor/supervisord.conf
