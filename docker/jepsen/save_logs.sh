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
done
