#!/bin/bash
set -ex

PG_MAJOR=$1

wait_pg() {
    tries=0
    ret=1
    while [ ${tries} -le 60 ]
    do
        if (echo "select 1" | su - postgres -c "psql --set ON_ERROR_STOP=1" >/dev/null 2>&1)
        then
            ret=0
            break
        else
            tries=$(( tries + 1 ))
            sleep 1
        fi
    done
    return ${ret}
}

pg_dropcluster --stop ${PG_MAJOR} main || true
echo "wal_level = replica" >> /etc/postgresql-common/createcluster.conf
pg_createcluster ${PG_MAJOR} main -d /var/lib/postgresql/data -- -k --auth-host=md5

sudo -u postgres mkdir -p /var/lib/postgresql/data/conf.d
mv /root/main_postgresql.conf /etc/postgresql/${PG_MAJOR}/main/postgresql.conf
mv /root/postgresql.conf /var/lib/postgresql/data/postgresql.conf
mv /root/pg_hba.conf /var/lib/postgresql/data/pg_hba.conf
chown postgres:postgres \
    /var/lib/postgresql/data/postgresql.conf \
    /var/lib/postgresql/data/pg_hba.conf
chmod 666 \
    /var/lib/postgresql/data/postgresql.conf \
    /var/lib/postgresql/data/pg_hba.conf

pg_ctlcluster ${PG_MAJOR} main start && \
if ! wait_pg
then
    exit 1
fi

sudo -u postgres psql --set ON_ERROR_STOP=1 -c "CREATE EXTENSION IF NOT EXISTS lwaldump"
sudo -u postgres psql --set ON_ERROR_STOP=1 -c "ALTER ROLE postgres SET search_path = pg_catalog, pg_temp"
sudo -u postgres psql --set ON_ERROR_STOP=1 -c "CREATE USER repl WITH ENCRYPTED PASSWORD 'repl' REPLICATION SUPERUSER"
sudo -u postgres psql --set ON_ERROR_STOP=1 -c "CREATE TABLE IF NOT EXISTS public.set (value integer primary key)"
sudo -u postgres psql --set ON_ERROR_STOP=1 -c "CHECKPOINT"

pg_ctlcluster ${PG_MAJOR} main stop
