set -euo pipefail
umask 077
root=${KAFKA_SECURE_DIR:-.kafka-secure}
mkdir "$root.lock"
trap 'rmdir "$root.lock"' EXIT

if [[ -e $root ]]; then
    echo "Secure Kafka state already exists. Refusing to replace identities." >&2
    exit 1
fi

stage=$(mktemp -d "$root.tmp.XXXXXX")
trap 'rm -rf "$stage"; rmdir "$root.lock"' EXIT
mkdir "$stage/broker" "$stage/clients"
openssl req -x509 -newkey rsa:3072 -nodes -days 365 -sha256 -subj /CN=discord-kafka-local-ca \
    -addext subjectKeyIdentifier=hash -addext basicConstraints=critical,CA:TRUE -addext keyUsage=critical,keyCertSign,cRLSign \
    -keyout "$stage/ca.key" -out "$stage/broker/ca.pem"
openssl rand -hex 32 > "$stage/broker/store.pass"
KAFKA_SECURE_DIR="$stage" bash docker_compose/kafka/secure/certificate.sh
openssl rand -base64 16 | tr '+/' '-_' | tr -d '=' > "$stage/broker/cluster.id"

for name in guild-consumer guild-outbox guild-scheduler guild-worker guild-sender; do
    printf 'KAFKA_SASL_USERNAME=%s\nKAFKA_SASL_PASSWORD=%s\n' "$name" "$(openssl rand -hex 32)" > "$stage/clients/$name.env"
done
cp "$stage/broker/ca.pem" "$stage/clients/ca.pem"
mv "$stage" "$root"
