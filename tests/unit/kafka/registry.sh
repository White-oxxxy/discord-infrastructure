set -euo pipefail
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
export KAFKA_SECURE_DIR="$work/state"
compose=(docker compose -f docker_compose/schema_registry-secure.yaml --profile secure)
services=$("${compose[@]}" config --services | sort | paste -sd ',' -)
[[ $services == kafka-secure,registry-envoy,registry-secure ]]
"${compose[@]}" config | awk '/^  registry-secure:$/ {show=1; next} /^[^ ]|^  [^ ]/ {show=0} show' > "$work/service"
grep -q /run/registry "$work/service"
grep -q "target: 8443" "$work/service"
grep -q "host_ip: 127.0.0.1" "$work/service"
if grep -Eq 'target: 8081|ca.key|/broker|/clients|PASSWORD' "$work/service"; then
    exit 1
fi

mkdir -p "$KAFKA_SECURE_DIR"/{broker,clients}
printf '%s\n' AAAAAAAAAAAAAAAAAAAAAQ > "$KAFKA_SECURE_DIR/broker/cluster.id"
touch "$KAFKA_SECURE_DIR/clients/ca.pem"
provision() {
    bash docker_compose/schema_registry/provision.sh bash "$work/client"
}

cat > "$work/client" <<'SCRIPT'
set -eu
case "$5" in
    */registry.sh)
        if [[ $7 != grant ]]; then
            printf '%s\n_schemas %s\n' "$6" "${TOPIC_ID:-BBBBBBBBBBBBBBBBBBBBBQ}"
        fi
        ;;
    */users.sh)
        read -r user
        read -r secret
        [[ $user == KAFKA_SASL_USERNAME=schema-registry ]]
        [[ $secret == "KAFKA_SASL_PASSWORD=$(cat "$KAFKA_SECURE_DIR/registry/password")" ]]
        ;;
    *) exit 1 ;;
esac
SCRIPT
provision
cp "$KAFKA_SECURE_DIR/registry/password" "$work/password"
provision
cmp "$work/password" "$KAFKA_SECURE_DIR/registry/password"
if TOPIC_ID=CCCCCCCCCCCCCCCCCCCCCQ provision >/dev/null; then
    exit 1
fi
mv "$KAFKA_SECURE_DIR/registry" "$work/original"
if provision || [[ -d $KAFKA_SECURE_DIR/registry ]]; then
    exit 1
fi

tls="$KAFKA_SECURE_DIR/registry-tls"
openssl verify -x509_strict -purpose sslserver -verify_ip 127.0.0.1 -CAfile "$tls/ca.pem" "$tls/envoy/cert.pem"
for name in guild-consumer guild-outbox analytics collector publisher; do
    openssl verify -x509_strict -purpose sslclient -CAfile "$tls/ca.pem" "$tls/$name/cert.pem"
    [[ ! -e $tls/$name/ca.key ]]
done
cp "$tls/publisher/cert.pem" "$tls/collector/cert.pem"
cp "$tls/publisher/key.pem" "$tls/collector/key.pem"
if bash docker_compose/schema_registry/certificates.sh; then
    exit 1
fi
