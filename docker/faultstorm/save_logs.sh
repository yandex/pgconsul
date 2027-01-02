#!/bin/bash

services="supervisor zookeeper pgconsul postgresql pgbouncer pg_resetup process_freezer rsync"

for i in 1 2 3
do
    mkdir -p logs/postgresql${i}
    mkdir -p logs/zookeeper${i}
    for service in $services
    do
        docker exec pgconsul_postgresql${i}_1 cat \
            /var/log/${service}/${service}.log > \
            logs/postgresql${i}/${service}.log 2>/dev/null || true
        docker exec pgconsul_zookeeper${i}_1 cat \
            /var/log/${service}/${service}.log > \
            logs/zookeeper${i}/${service}.log 2>/dev/null || true
    done
    docker exec pgconsul_postgresql${i}_1 supervisorctl status > \
        logs/postgresql${i}/supervisor_status.log 2>&1 || true
    docker exec pgconsul_postgresql${i}_1 ps -eo pid,ppid,stat,etimes,comm > \
        logs/postgresql${i}/processes.log 2>&1 || true
done

mkdir -p logs/faultstorm
docker cp pgconsul_faultstorm_1:/logs/operations.log logs/faultstorm/operations.log 2>/dev/null || true
docker cp pgconsul_faultstorm_1:/logs/scenario.log logs/faultstorm/scenario.log 2>/dev/null || true
docker cp pgconsul_faultstorm_1:/tmp/load.log logs/faultstorm/load.log 2>/dev/null || true
