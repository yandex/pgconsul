#!/bin/bash

for i in 1 2 3
do
    mkdir -p logs/postgresql${i}
    mkdir -p logs/zookeeper${i}
    docker exec pgconsul_postgresql${i}_1 cat \
        /var/log/pgconsul/pgconsul.log > \
        logs/postgresql${i}/pgconsul.log
    docker exec pgconsul_postgresql${i}_1 cat \
        /var/log/pgbouncer.log > \
        logs/postgresql${i}/pgbouncer.log
    docker exec pgconsul_postgresql${i}_1 cat \
        /var/log/postgresql/postgresql-main.log > \
        logs/postgresql${i}/postgresql.log
    docker logs --tail all pgconsul_zookeeper${i}_1 > \
        logs/zookeeper${i}/zk.log 2>&1
done
