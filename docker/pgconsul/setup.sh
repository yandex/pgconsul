#!/bin/bash
set -ex

PGDATA="/var/lib/postgresql/data"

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

make_config() {
    cat /root/postgresql.conf > ${PGDATA}/postgresql.conf
    cat /root/pg_hba.conf > ${PGDATA}/pg_hba.conf
    chown postgres:postgres ${PGDATA}/postgresql.conf ${PGDATA}/pg_hba.conf
    cp /root/main_postgresql.conf /etc/postgresql/14/main/postgresql.conf
    sudo -u postgres mkdir -p ${PGDATA}/conf.d
}

supervisorctl stop pgconsul

pg_createcluster 14 main -d ${PGDATA} -- -k --auth-host=md5
make_config
pg_ctlcluster 14 main start && \
if ! wait_pg
then
    exit 1
fi
sudo -u postgres psql --set ON_ERROR_STOP=1 -c "CREATE EXTENSION IF NOT EXISTS lwaldump"
sudo -u postgres psql --set ON_ERROR_STOP=1 -c "ALTER ROLE postgres SET search_path = pg_catalog, pg_temp"
sudo -u postgres psql --set ON_ERROR_STOP=1 -c "CREATE USER repl WITH ENCRYPTED PASSWORD 'repl' REPLICATION SUPERUSER"
sudo -u postgres psql --set ON_ERROR_STOP=1 -c "CREATE TABLE IF NOT EXISTS set (value integer primary key)"

su - postgres -c "/usr/local/bin/gen_rec_conf.sh ${PRIMARY} ${PGDATA}/conf.d/recovery.conf"
