set -euo pipefail
work=$(mktemp -d)
export KAFKA_SECURE_DIR="$work/state"
export KAFKA_SECURE_PORT=${TEST_KAFKA_SECURE_PORT:-39179}
export REGISTRY_SECURE_PORT=${TEST_GUILD_REGISTRY_PORT:-39182}
compose=(docker compose -p "secure-test-$$" -f docker_compose/schema_registry-secure.yaml --profile secure)
cleanup() {
    "${compose[@]}" down -v
    rm -rf "$work"
}
trap cleanup EXIT

bash docker_compose/kafka/secure/init.sh
if bash docker_compose/kafka/secure/init.sh; then
    exit 1
fi

"${compose[@]}" up -d --wait --wait-timeout 90 kafka-secure
bash docker_compose/kafka/secure/provision.sh "${compose[@]}"
cp "$KAFKA_SECURE_DIR/manifest" "$work/first"
"${compose[@]}" down
"${compose[@]}" up -d --wait --wait-timeout 90 kafka-secure
bash docker_compose/kafka/secure/provision.sh "${compose[@]}"
cmp "$work/first" "$KAFKA_SECURE_DIR/manifest"
bash docker_compose/schema_registry/provision.sh "${compose[@]}"
"${compose[@]}" up -d --wait --wait-timeout 90 registry-envoy
printf '%s\n' '[schema_registry]' 'url = "http://localhost:8081"' 'auto_register = false' '[kafka]'  'security_protocol = "PLAINTEXT"' 'bootstrap_servers = ["localhost:9092"]' \
    '[taskiq]' 'security_protocol = "PLAINTEXT"' 'bootstrap_servers = ["localhost:9092"]' > "$work/base.toml"
bash docker_compose/kafka/secure/release.sh "$work/base.toml" "${compose[@]}"
for role in consumer outbox taskiq; do
    files=("$KAFKA_SECURE_DIR"/release.*/config/"$role.toml")
    [[ ${#files[@]} == 1 ]]
    file=${files[0]}
    grep -Fxq 'security_protocol = "SASL_SSL"' "$file"
    grep -Fxq 'sasl_mechanism = "SCRAM-SHA-512"' "$file"
    grep -Fxq "bootstrap_servers = [\"127.0.0.1:$KAFKA_SECURE_PORT\"]" "$file"
    [[ $(grep -c '^security_protocol = "SASL_SSL"' "$file") -eq 2 ]]
    grep -Fxq "ssl_ca_location = '$KAFKA_SECURE_DIR/clients/ca.pem'" "$file"
    if [[ $role == taskiq ]]; then
        if grep -Fq '[schema_registry]' "$file"; then
            exit 1
        fi
    else
        grep -Fxq "url = \"https://127.0.0.1:$REGISTRY_SECURE_PORT\"" "$file"
        grep -Fxq "ssl_key_location = '$KAFKA_SECURE_DIR/registry-tls/guild-$role/key.pem'" "$file"
        grep -Fxq 'auto_register = false' "$file"
    fi
    if grep -Eq 'sasl_(username|password)' "$file"; then
        exit 1
    fi
done
"${compose[@]}" exec -T kafka-secure kafka-console-producer --bootstrap-server localhost:29092 \
    --producer.config /dev/shm/admin.properties --topic discord.collector.directory.v1 --sync <<< observation
docker run --rm -i --network "secure-test-$$_default" -v "$KAFKA_SECURE_DIR/clients:/clients:ro" \
    "confluentinc/cp-kafka:${CONFLUENT_VERSION:-7.8.0}" bash < tests/integration/kafka/secure_clients.sh
offsets=$("${compose[@]}" exec -T kafka-secure kafka-get-offsets --bootstrap-server localhost:29092 \
    --command-config /dev/shm/admin.properties --topic 'discord\..*')
for topic in discord.collector.directory.v1 discord.guilddirectory.members.v1; do
    grep -Fxq "$topic:0:1" <<< "$offsets"
done
