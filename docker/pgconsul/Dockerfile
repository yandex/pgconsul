FROM pgconsul:base

ENV ENABLE_RESETUP=no
ENV ENABLE_FREEZER=no

COPY docker/pgconsul/supervisor.conf /etc/supervisor/conf.d/pgconsul.conf
COPY docker/pgconsul/pg_resetup.supervisor.conf /etc/supervisor/conf.d/pg_resetup.conf
COPY docker/faultstorm/process_freezer.supervisor.conf /etc/supervisor/conf.d/process_freezer.conf
COPY docker/pgconsul/entrypoint.sh /usr/local/bin/entrypoint.sh

# pgconsul code is volume-mounted at /repo at runtime. Symlink the package
# into system site-packages so `import pgconsul` resolves, and symlink the
# entry-point scripts into /usr/local/bin.
RUN ln -sf /repo/src /usr/local/lib/python3.10/dist-packages/pgconsul && \
    ln -sf /repo/bin/pgconsul /usr/local/bin/pgconsul && \
    ln -sf /repo/bin/pgconsul-util /usr/local/bin/pgconsul-util && \
    chmod +x /usr/local/bin/entrypoint.sh
