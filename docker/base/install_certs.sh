#!/bin/bash
# Install the TLS certificate for the current container's hostname.
# Called at container start (entrypoint.sh) before supervisor starts.
set -ex

FQDN=$(hostname -f 2>/dev/null || hostname)
CERTS_DIR=/usr/share/pgconsul-certs
HOSTS_DIR="$CERTS_DIR/hosts"

mkdir -p /etc/zk-ssl

# Copy CA certificate
cp "$CERTS_DIR/ca/ca.cert.pem" /etc/zk-ssl/ca.cert.pem

# Try the exact FQDN, then hostname without domain
if [ -d "$HOSTS_DIR/$FQDN" ]; then
    HOST_DIR="$HOSTS_DIR/$FQDN"
elif [ -d "$HOSTS_DIR/$(hostname)" ]; then
    HOST_DIR="$HOSTS_DIR/$(hostname)"
else
    echo "WARNING: no pre-generated certificate for '$FQDN', generating on the fly"
    openssl genrsa -out /etc/zk-ssl/server.key -passout pass:testpassword123 4096
    openssl req -new -key /etc/zk-ssl/server.key -out /tmp/server.csr \
        -passin pass:testpassword123 \
        -subj "/C=NL/ST=Test/L=Test/O=Test/OU=Test/CN=$FQDN"
    openssl x509 -req -days 3650 -in /tmp/server.csr \
        -CA "$CERTS_DIR/ca/ca.cert.pem" -CAkey "$CERTS_DIR/ca/ca.key" \
        -CAcreateserial -out /etc/zk-ssl/server.crt -passin pass:testpassword123
    rm -f /tmp/server.csr
    chmod 755 /etc/zk-ssl/*
    exit 0
fi

cp "$HOST_DIR/server.key" /etc/zk-ssl/server.key
cp "$HOST_DIR/server.crt" /etc/zk-ssl/server.crt

# If we are a zookeeper node, install the truststore and server keystore
if [[ "$FQDN" == *"zookeeper"* ]]; then
    cp "$CERTS_DIR/ca/truststore.jks" /etc/zk-ssl/truststore.jks
    cp "$HOST_DIR/server.jks" /etc/zk-ssl/server.jks
fi

chmod 755 /etc/zk-ssl/*