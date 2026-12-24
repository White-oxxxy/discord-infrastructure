set -euo pipefail
umask 077
root=${KAFKA_SECURE_DIR:-.kafka-secure}
stage=$(mktemp -d "$root/.cert.XXXXXX")
trap 'rm -rf "$stage"' EXIT

openssl req -new -newkey rsa:2048 -nodes -subj /CN=kafka-secure \
    -keyout "$stage/server.key" -out "$stage/server.csr"
printf '%s\n' 'subjectAltName=DNS:kafka-secure,DNS:localhost,IP:127.0.0.1' \
    'subjectKeyIdentifier=hash' 'authorityKeyIdentifier=keyid:always' \
    'keyUsage=critical,digitalSignature,keyEncipherment' 'basicConstraints=critical,CA:FALSE' 'extendedKeyUsage=serverAuth,clientAuth' > "$stage/extensions"
openssl x509 -req -in "$stage/server.csr" -CA "$root/broker/ca.pem" -CAkey "$root/ca.key" \
    -set_serial "0x$(openssl rand -hex 16)" -days 90 -sha256 -extfile "$stage/extensions" -out "$stage/server.pem"
openssl pkcs12 -export -in "$stage/server.pem" -inkey "$stage/server.key" \
    -certfile "$root/broker/ca.pem" -passout "file:$root/broker/store.pass" -out "$stage/server.p12"
openssl verify -x509_strict -purpose sslserver -verify_ip 127.0.0.1 -CAfile "$root/broker/ca.pem" "$stage/server.pem"
openssl verify -x509_strict -purpose sslclient -CAfile "$root/broker/ca.pem" "$stage/server.pem"
mv "$stage/server.pem" "$root/server.pem"
mv "$stage/server.p12" "$root/broker/server.p12"
