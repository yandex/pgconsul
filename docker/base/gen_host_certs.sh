#!/bin/bash
# Generate a CA and per-host TLS certificates for the test stand.
# Called at base-image build time with hostnames as arguments.
set -ex

CERTS_DIR=/usr/share/pgconsul-certs
CA_DIR="$CERTS_DIR/ca"
HOSTS_DIR="$CERTS_DIR/hosts"

mkdir -p "$CA_DIR" "$HOSTS_DIR"

# Generate CA key and self-signed certificate
openssl genrsa -out "$CA_DIR/ca.key" -passout pass:testpassword123 4096
openssl req -new -x509 -days 3650 \
    -key "$CA_DIR/ca.key" \
    -out "$CA_DIR/ca.cert.pem" \
    -passin pass:testpassword123 \
    -subj "/C=NL/ST=Test/L=Test/O=Test/OU=Test/CN=pgconsul-test-ca"

# Generate a truststore (Java keystore) from the CA certificate
keytool -import -trustcacerts -alias yandex \
    -file "$CA_DIR/ca.cert.pem" \
    -keystore "$CA_DIR/truststore.jks" \
    -storepass testpassword123 -noprompt

# Generate a server certificate for each hostname
for fqdn in "$@"; do
    host_dir="$HOSTS_DIR/$fqdn"
    mkdir -p "$host_dir"

    openssl genrsa -out "$host_dir/server.key" -passout pass:testpassword123 4096
    openssl req -new \
        -key "$host_dir/server.key" \
        -out "$host_dir/server.csr" \
        -passin pass:testpassword123 \
        -subj "/C=NL/ST=Test/L=Test/O=Test/OU=Test/CN=$fqdn"
    openssl x509 -req -days 3650 \
        -in "$host_dir/server.csr" \
        -CA "$CA_DIR/ca.cert.pem" \
        -CAkey "$CA_DIR/ca.key" \
        -CAcreateserial \
        -out "$host_dir/server.crt" \
        -passin pass:testpassword123

    # Package server cert + key into a Java keystore (for ZooKeeper)
    openssl pkcs12 -export \
        -in "$host_dir/server.crt" \
        -inkey "$host_dir/server.key" \
        -out "$host_dir/server.p12" \
        -passout pass:testpassword321 \
        -name "$fqdn"
    keytool -importkeystore \
        -destkeystore "$host_dir/server.jks" \
        -srckeystore "$host_dir/server.p12" \
        -deststorepass testpassword321 \
        -srcstoretype PKCS12 \
        -srcstorepass testpassword321 \
        -alias "$fqdn"
    rm -f "$host_dir/server.p12" "$host_dir/server.csr"
    chmod 755 "$host_dir"/*.pem "$host_dir"/*.jks "$host_dir"/*.key 2>/dev/null || true
done

echo "Generated certs for hosts: $*"