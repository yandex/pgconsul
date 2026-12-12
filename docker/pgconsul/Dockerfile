FROM pgconsul:base

COPY docker/pgconsul/supervisor.conf /etc/supervisor/conf.d/pgconsul.conf
COPY docker/pgconsul/entrypoint.sh /usr/local/bin/entrypoint.sh

# pgconsul code is volume-mounted at /repo at runtime. Symlink the package
# into system site-packages so `import pgconsul` resolves, and symlink the
# entry-point scripts into /usr/local/bin.
RUN chmod +x /usr/local/bin/entrypoint.sh
