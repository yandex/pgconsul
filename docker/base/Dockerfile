FROM ubuntu:jammy

# Everything heavy and rarely changing lives here: all images of the test stand
# are built FROM pgconsul:base and only add their configs and the pgconsul code.
ARG PG_MAJOR=14
ARG ZK_VERSION=3.9.7
ARG FAULTSTORM_REPO=git+https://github.com/munakoiso/faultstorm.git
ARG FAULTSTORM_COMMIT=main

ENV container=docker
ENV DEBIAN_FRONTEND=noninteractive
ENV PG_MAJOR=$PG_MAJOR
ENV ZK_VERSION=$ZK_VERSION
ENV LEIN_ROOT=1
ENV USE_PGXS=1
ENV POSTGRESQL_DATADIR=/var/lib/postgresql/data

# ---------------------------------------------------------------------------
# apt repositories: PostgreSQL, Docker CLI
# ---------------------------------------------------------------------------
RUN echo 'APT::Install-Recommends "0"; \n\
APT::Get::Assume-Yes "true"; \n\
APT::Get::allow-downgrades "true"; \n\
APT::Install-Suggests "0";' > /etc/apt/apt.conf.d/01buildconfig && \
    apt-get update && \
    apt-get install -qq --no-install-recommends ca-certificates curl gnupg gpg gpg-agent locales lsb-release wget && \
    for attempt in 1 2 3 4 5; do \
        wget --tries=1 --timeout=30 -O keyring.asc https://www.postgresql.org/media/keys/ACCC4CF8.asc && break; \
        if [ "$attempt" = 5 ]; then exit 1; fi; \
        sleep "$attempt"; \
    done && \
    apt-key add keyring.asc && \
    echo "deb http://apt.postgresql.org/pub/repos/apt jammy-pgdg main" > /etc/apt/sources.list.d/pgdg.list && \
    install -m 0755 -d /etc/apt/keyrings && \
    curl -fsSL https://download.docker.com/linux/ubuntu/gpg | gpg --dearmor -o /etc/apt/keyrings/docker.gpg && \
    chmod a+r /etc/apt/keyrings/docker.gpg && \
    echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.gpg] https://download.docker.com/linux/ubuntu $(lsb_release -cs) stable" \
        > /etc/apt/sources.list.d/docker.list && \
    locale-gen en_US.UTF-8

# ---------------------------------------------------------------------------
# Common packages: tools, libraries, runtime dependencies shared by all images
# ---------------------------------------------------------------------------
RUN apt-get update && \
    apt-get install \
        bind9-host \
        build-essential \
        coreutils \
        docker-ce-cli \
        faketime \
        gcc \
        git \
        gnuplot \
        iproute2 \
        iptables \
        iputils-ping \
        less \
        libjna-java \
        libpq-dev \
        lsof \
        net-tools \
        openjdk-11-jre-headless \
        openssh-server \
        openssl \
        pgbouncer \
        python3-daemon \
        python3-dev \
        python3-kazoo \
        python3-pip \
        python3-psycopg2 \
        python3-setuptools \
        python3-venv \
        python3-wheel \
        rsync \
        sudo \
        telnet

# ---------------------------------------------------------------------------
# PostgreSQL: server, client, dev headers, contrib extensions
# ---------------------------------------------------------------------------
RUN echo "wal_level = replica" >> /etc/postgresql-common/createcluster.conf && \
    apt-get install \
        libpq5 \
        postgresql-$PG_MAJOR \
        postgresql-client-$PG_MAJOR \
        postgresql-client-common \
        postgresql-common \
        postgresql-server-dev-$PG_MAJOR && \
    ln -s /usr/lib/postgresql/$PG_MAJOR/bin /usr/bin/postgresql && \
    pg_dropcluster $PG_MAJOR main && \
    pg_createcluster $PG_MAJOR main -d /var/lib/postgresql/data -- -k --auth-host=md5

# lwaldump: WAL inspection extension for pgconsul
RUN git clone https://github.com/g0djan/lwaldump.git /tmp/lwaldump && \
    cd /tmp/lwaldump && git checkout REL_13_STABLE && make -s && make -s install && \
    rm -rf /tmp/lwaldump

# repl_mon: replication monitoring extension
RUN git clone https://github.com/man-brain/repl_mon /tmp/repl_mon && \
    cd /tmp/repl_mon && make -s && make -s install && \
    rm -rf /tmp/repl_mon

# ---------------------------------------------------------------------------
# Python: supervisor, setuptools, psycopg2 for test helpers
# ---------------------------------------------------------------------------
RUN pip3 install git+https://github.com/Supervisor/supervisor.git@4.2.5 && \
    pip3 install wheel "setuptools>=68.0" psycopg2-binary && \
    update-alternatives --install /usr/bin/python python /usr/bin/python3 1

# ---------------------------------------------------------------------------
# ZooKeeper: distributed coordinator for pgconsul
# ---------------------------------------------------------------------------
RUN for attempt in 1 2 3 4 5; do \
        wget --tries=1 --timeout=60 -O /tmp/zookeeper.tar.gz \
            "https://downloads.apache.org/zookeeper/zookeeper-${ZK_VERSION}/apache-zookeeper-${ZK_VERSION}-bin.tar.gz" && break; \
        if [ "$attempt" = 5 ]; then exit 1; fi; \
        sleep "$attempt"; \
    done && \
    tar -xzf /tmp/zookeeper.tar.gz -C /opt && \
    mv /opt/apache-zookeeper-${ZK_VERSION}-bin /opt/zookeeper && \
    rm -f /tmp/zookeeper.tar.gz && \
    mkdir -p /var/log/zookeeper
COPY docker/zookeeper/zoo.cfg /opt/zookeeper/conf/zoo.cfg

# ---------------------------------------------------------------------------
# Jepsen: Clojure test framework (lein + maven deps cached in ~/.m2)
# ---------------------------------------------------------------------------
RUN wget -O /usr/bin/lein https://raw.githubusercontent.com/technomancy/leiningen/stable/bin/lein && \
    chmod +x /usr/bin/lein
COPY docker/jepsen/jepsen /root/jepsen
RUN cd /root/jepsen && lein install && lein deps

# ---------------------------------------------------------------------------
# faultstorm: fault injection framework, pre-pinned to a stable base commit
# ---------------------------------------------------------------------------
RUN pip3 install --timeout 120 --retries 3 "faultstorm[postgres] @ ${FAULTSTORM_REPO}@${FAULTSTORM_COMMIT}" && \
    SCRIPTS_DIR=$(python3 -c "from faultstorm.scripts import get_script_path; import os; print(os.path.dirname(get_script_path('process_freezer.sh')))") && \
    install -m 755 "$SCRIPTS_DIR/process_freezer.sh" /usr/local/bin/process_freezer.sh && \
    mkdir -p /usr/share/faultstorm && \
    cp "$SCRIPTS_DIR/process_freezer.supervisor.conf" /usr/share/faultstorm/process_freezer.conf

# ---------------------------------------------------------------------------
# pgconsul: virtualenv with dependencies (pgconsul itself is mounted from
# the host at runtime via a volume, see docker-compose.yml)
# ---------------------------------------------------------------------------
COPY requirements.txt Makefile setup.py /repo/
RUN python3 -m venv /opt/yandex/pgconsul && \
    /opt/yandex/pgconsul/bin/pip install wheel && \
    /opt/yandex/pgconsul/bin/pip install --pre -r /repo/requirements.txt

# ---------------------------------------------------------------------------
# SSH: static throwaway keypair, every container is both client and server
# ---------------------------------------------------------------------------
COPY docker/base/ssh/id_rsa docker/base/ssh/id_rsa.pub /root/.ssh/
RUN echo 'HostKeyAlgorithms +ssh-rsa\nPubkeyAcceptedKeyTypes +ssh-rsa' >> /etc/ssh/sshd_config && \
    cp /root/.ssh/id_rsa.pub /root/.ssh/authorized_keys && \
    chmod 700 /root/.ssh && \
    chmod 600 /root/.ssh/id_rsa

# ---------------------------------------------------------------------------
# TLS certificates: generate a CA and one server certificate covering every
# test-stand host via Subject Alternative Names. Called once at build time;
# the result in /etc/zk-ssl/ is shared by every container.
# ---------------------------------------------------------------------------
COPY docker/base/test_hosts.txt /usr/share/pgconsul-certs/test_hosts.txt
COPY docker/base/generate_certs.sh docker/base/entrypoint.sh /usr/local/bin/
RUN /usr/local/bin/generate_certs.sh $(cat /usr/share/pgconsul-certs/test_hosts.txt)

# ---------------------------------------------------------------------------
# Test stand configuration: config files, directories, permissions, and
# initial PostgreSQL bootstrap. The quorum config is the default for all
# variants (behave, jepsen, faultstorm); child images only overwrite the
# supervisor program configs and install pgconsul from src/.
# ---------------------------------------------------------------------------
COPY docker/base/supervisord.conf /etc/supervisor/supervisord.conf
COPY docker/base/ssh.conf /etc/supervisor/conf.d/ssh.conf
COPY docker/pgconsul/supervisor.conf /etc/supervisor/conf.d/pgconsul.conf
COPY docker/backup/rsync.secrets /etc/rsync.secrets
COPY docker/backup/rsyncd.conf /etc/rsyncd.conf
COPY docker/pgconsul/pgconsul.conf /etc/pgconsul.conf
COPY docker/pgconsul/pgbouncer.ini /etc/pgbouncer/pgbouncer.ini
COPY docker/pgconsul/userlist.txt /etc/pgbouncer/userlist.txt
COPY docker/pgconsul/sudoers /etc/sudoers.d/pgconsul
COPY docker/pgconsul/archive.passwd /etc/archive.passwd
COPY docker/pgconsul/postgresql.conf $POSTGRESQL_DATADIR/postgresql.conf
COPY docker/pgconsul/pg_hba.conf $POSTGRESQL_DATADIR/pg_hba.conf
COPY docker/pgconsul/main_postgresql.conf /etc/postgresql/$PG_MAJOR/main/postgresql.conf
COPY docker/pgconsul/main_postgresql.conf /root/main_postgresql.conf
COPY docker/pgconsul/pg_hba.conf /root/pg_hba.conf
COPY docker/pgconsul/postgresql.conf /root/postgresql.conf
COPY docker/pgconsul/promote /usr/bin/promote
COPY docker/pgconsul/pgpass /var/lib/postgresql/.pgpass
COPY docker/pgconsul/pgpass /root/.pgpass
COPY docker/pgconsul/gen_rec_conf.sh /usr/local/bin/gen_rec_conf.sh
COPY docker/pgconsul/setup.sh /usr/local/bin/setup.sh
COPY docker/pgconsul/pg_resetup.py /usr/local/bin/pg_resetup.py
COPY docker/pgconsul/gen_rec_conf_with_slot.sh docker/pgconsul/gen_rec_conf_without_slot.sh \
     docker/pgconsul/cleanup_stale_postmaster_pid.sh /usr/local/bin/

RUN chmod 666 $POSTGRESQL_DATADIR/postgresql.conf $POSTGRESQL_DATADIR/pg_hba.conf && \
    chmod 600 /etc/archive.passwd /etc/rsync.secrets /var/lib/postgresql/.pgpass /root/.pgpass && \
    chmod 755 /usr/bin/promote && \
    chmod +x /usr/local/bin/setup.sh /usr/local/bin/gen_rec_conf.sh && \
    cp /etc/postgresql/$PG_MAJOR/main/pg_ident.conf $POSTGRESQL_DATADIR && \
    mkdir -p $POSTGRESQL_DATADIR/conf.d /archive /var/log/supervisor /var/log/pgconsul \
        /var/run/pgconsul /var/run/postgresql /var/run/postgresql/pg_stat_tmp && \
    chown backup:backup /archive && \
    chown postgres:postgres $POSTGRESQL_DATADIR/pg_ident.conf $POSTGRESQL_DATADIR/conf.d \
        /etc/archive.passwd /var/log/postgresql /var/log/pgconsul \
        /var/run/pgconsul /var/run/postgresql /var/run/postgresql/pg_stat_tmp \
        /var/lib/postgresql/.pgpass && \
    touch /var/log/pgbouncer.log && chown postgres:postgres /var/log/pgbouncer.log && \
    su postgres -c "echo 'CHECKPOINT;' | /usr/bin/postgresql/postgres --single -D $POSTGRESQL_DATADIR postgres" && \
    su postgres -c "echo 'CREATE EXTENSION IF NOT EXISTS lwaldump; ALTER ROLE postgres SET search_path = pg_catalog, pg_temp;' | /usr/bin/postgresql/postgres --single -D $POSTGRESQL_DATADIR postgres"

CMD ["/usr/local/bin/entrypoint.sh"]
