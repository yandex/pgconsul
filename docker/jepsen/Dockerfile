FROM pgconsul:base

# Dependencies are already in ~/.m2 from the base image, re-copying the sources
# keeps test changes out of the base layer.
COPY docker/jepsen/jepsen /root/jepsen

RUN chmod +x /root/jepsen/run.sh
