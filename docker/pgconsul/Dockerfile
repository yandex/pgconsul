FROM pgconsul:base

# Supervisor programs for the behave test stand: pgconsul + pgbouncer.
# The base image has the HA supervisor config; behave uses a different one.
COPY tests/conf/pgconsul.supervisor /etc/supervisor/conf.d/pgconsul.conf
COPY tests/conf/pgbouncer.supervisor /etc/supervisor/conf.d/pgbouncer.conf