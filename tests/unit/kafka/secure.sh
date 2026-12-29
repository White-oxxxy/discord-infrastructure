set -euo pipefail

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
export KAFKA_SECURE_DIR="$work/state"
secure=$(docker compose -f docker_compose/kafka-secure.yaml --profile secure config --services)
[[ $secure == kafka-secure ]]

bash docker_compose/kafka/secure/init.sh 2>"$work/init.log" || { cat "$work/init.log" >&2; exit 1; }
cp "$KAFKA_SECURE_DIR/server.pem" "$work/first.pem"
cp "$KAFKA_SECURE_DIR/broker/cluster.id" "$work/cluster.id"
bash docker_compose/kafka/secure/certificate.sh
cd "$KAFKA_SECURE_DIR"
if cmp -s server.pem "$work/first.pem"; then
    exit 1
fi
cmp broker/cluster.id "$work/cluster.id"
[[ $(cat broker/cluster.id) =~ ^[A-Za-z0-9_-]{21}[AQgw]$ ]]
[[ -f ca.key && ! -e broker/ca.key && ! -e clients/ca.key ]]
cmp clients/ca.pem broker/ca.pem
openssl verify -x509_strict -CAfile clients/ca.pem -purpose sslserver -verify_hostname localhost server.pem
openssl verify -x509_strict -CAfile clients/ca.pem -purpose sslserver -verify_hostname kafka-secure server.pem
openssl verify -x509_strict -CAfile clients/ca.pem -purpose sslserver -verify_ip 127.0.0.1 server.pem
openssl verify -x509_strict -CAfile clients/ca.pem -purpose sslclient server.pem
if openssl verify -x509_strict -CAfile clients/ca.pem -verify_hostname wrong.example server.pem 2>/dev/null; then
    exit 1
fi
[[ $(grep -h '^KAFKA_SASL_PASSWORD=' clients/*.env | sort -u | wc -l) -eq 6 ]]
grep -Fxq 'KAFKA_SASL_USERNAME=guild-history-worker' clients/guild-history-worker.env
[[ -z $(find . \( -perm -004 -o -perm -040 \) -print) ]]
