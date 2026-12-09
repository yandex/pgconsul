#!/bin/bash
# Container entrypoint: install the right TLS certificate for this host,
# recreate runtime directories (lost because /var/run is a tmpfs symlink),
# install pgconsul from the mounted source, then start supervisord.
set -ex
/usr/local/bin/install_certs.sh
mkdir -p /var/run/pgconsul /var/run/postgresql /var/run/postgresql/pg_stat_tmp /var/log/pgconsul
chown postgres:postgres /var/run/pgconsul /var/run/postgresql /var/run/postgresql/pg_stat_tmp /var/log/pgconsul
# Install pgconsul entry points from the volume-mounted source code, then
# symlink src/ into the venv so `import pgconsul` resolves to the mounted
# code (setup.py uses package_dir={'pgconsul': 'src'}, so the editable
# install alone doesn't set up the import path correctly).
# Only postgresql containers mount the project at /repo; others have the
# build-time COPY of requirements.txt/setup.py but no src/, so skip them.
if [ -d /repo/src ]; then
    /opt/yandex/pgconsul/bin/pip install -e /repo
    ln -sf /repo/src /opt/yandex/pgconsul/lib/python3.10/site-packages/pgconsul
    ln -sf /opt/yandex/pgconsul/bin/pgconsul /usr/local/bin/pgconsul
    ln -sf /opt/yandex/pgconsul/bin/pgconsul-util /usr/local/bin/pgconsul-util
    chown -R postgres:postgres /opt/yandex/pgconsul
fi
exec /usr/local/bin/supervisord -c /etc/supervisor/supervisord.conf