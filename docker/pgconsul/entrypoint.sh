#!/bin/bash
# pgconsul container entrypoint (postgresql nodes).
# Install pgconsul from the volume-mounted source, generate the initial
# recovery config for replicas, then start supervisord.
set -ex

# Install pgconsul entry points from the volume-mounted source code, then
# symlink src/ into the venv so `import pgconsul` resolves to the mounted
# code (setup.py uses package_dir={'pgconsul': 'src'}, so the editable
# install alone doesn't set up the import path correctly).
if [ -d /repo/src ]; then
    /opt/yandex/pgconsul/bin/pip install -e /repo
    ln -sf /repo/src /opt/yandex/pgconsul/lib/python3.10/site-packages/pgconsul
    ln -sf /opt/yandex/pgconsul/bin/pgconsul /usr/local/bin/pgconsul
    ln -sf /opt/yandex/pgconsul/bin/pgconsul-util /usr/local/bin/pgconsul-util
    chown -R postgres:postgres /opt/yandex/pgconsul
fi

# Replicas: generate the initial recovery.conf so postgres starts connected
# to the primary on first boot (pgconsul regenerates it afterwards).
if [ "$(hostname)" != "pgconsul_postgresql1_1" ]; then
    sudo -u postgres /usr/local/bin/gen_rec_conf.sh pgconsul_postgresql1_1.pgconsul_pgconsul_net \
        /var/lib/postgresql/data/conf.d/recovery.conf
fi

exec /usr/local/bin/supervisord -c /etc/supervisor/supervisord.conf
