FROM pgconsul:base

# pgconsul-specific entrypoint: runtime dirs, TLS cert install, pgconsul
# install from /repo, recovery config for replicas, then supervisord.
COPY docker/pgconsul/entrypoint.sh /usr/local/bin/entrypoint.sh
