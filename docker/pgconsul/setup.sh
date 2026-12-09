#!/bin/bash
set -ex

PG_MAJOR=$1
PRIMARY=$2
PGDATA="/var/lib/postgresql/${PG_MAJOR}/main"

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
    echo "include = '${PGDATA}/postgresql.conf'" > /etc/postgresql/${PG_MAJOR}/main/postgresql.conf
    echo "data_directory = '${PGDATA}'" >> /etc/postgresql/${PG_MAJOR}/main/postgresql.conf
    echo "hba_file = '${PGDATA}/pg_hba.conf'" >> ${PGDATA}/postgresql.conf
    echo "ident_file = '/etc/postgresql/${PG_MAJOR}/main/pg_ident.conf'" >> ${PGDATA}/postgresql.conf
    echo "include_if_exists = '${PGDATA}/conf.d/recovery.conf'" >> ${PGDATA}/postgresql.conf
}

supervisorctl stop pgconsul

pg_createcluster ${PG_MAJOR} main -- -k --auth-host=md5
make_config
sudo -u postgres mkdir ${PGDATA}/conf.d
pg_ctlcluster ${PG_MAJOR} main start && \
if ! wait_pg
then
    exit 1
fi
sudo -u postgres psql --set ON_ERROR_STOP=1 -c "CREATE EXTENSION IF NOT EXISTS lwaldump"
sudo -u postgres psql --set ON_ERROR_STOP=1 -c "ALTER ROLE postgres SET search_path = pg_catalog, pg_temp"
sudo -u postgres psql --set ON_ERROR_STOP=1 -c "CREATE USER repl WITH ENCRYPTED PASSWORD 'repl' REPLICATION SUPERUSER"
sudo -u postgres psql --set ON_ERROR_STOP=1 -c "CREATE TABLE IF NOT EXISTS set (value integer primary key)"

su - postgres -c "/usr/local/bin/gen_rec_conf.sh ${PRIMARY} ${PGDATA}/conf.d/recovery.conf" 
