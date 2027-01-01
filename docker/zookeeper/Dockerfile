FROM pgconsul:base

ENV ENABLE_FREEZER=no

COPY docker/zookeeper/zookeeper.conf /etc/supervisor/conf.d/zookeeper.conf
COPY docker/faultstorm/process_freezer.supervisor.conf /etc/supervisor/conf.d/process_freezer.conf
COPY docker/zookeeper/pre.sh /opt/zookeeper/bin/pre.sh
