set -euo pipefail

source tests/fixtures/secure_mounts.sh

work=$(mktemp -d)
export KAFKA_SECURE_DIR="$work/state"
export KAFKA_SECURE_PORT=${TEST_REGISTRY_KAFKA_PORT:-39180}
export REGISTRY_SECURE_PORT=${TEST_REGISTRY_SECURE_PORT:-39181}
project="registry-test-$$"
compose=(docker compose -p "$project" -f docker_compose/schema_registry-secure.yaml --profile secure)

cleanup() {
    "${compose[@]}" down -v
    rm -rf "$work"
}
trap cleanup EXIT

start_registry() {
    "${compose[@]}" up -d --wait --wait-timeout 90 kafka-secure
    bash docker_compose/schema_registry/provision.sh "${compose[@]}"
    prepare_registry_mounts
    "${compose[@]}" up -d --wait --wait-timeout 90 registry-envoy
}

request() {
    "${compose[@]}" exec -T registry-secure curl -fsS "http://127.0.0.1:8081/$1" "${@:2}"
}

bash docker_compose/kafka/secure/init.sh 2>"$work/init.log"
prepare_broker_mount
start_registry
cp "$KAFKA_SECURE_DIR/registry.manifest" "$work/first"
schema='{"schemaType":"PROTOBUF","schema":"syntax = \"proto3\"; message Sample { string value = 1; }"}'
registered=$(request subjects/sample/versions -H 'Content-Type: application/vnd.schemaregistry.v1+json' -d "$schema")
[[ $registered =~ ^\{\"id\":[1-9][0-9]*\}$ ]]
"${compose[@]}" down
start_registry
cmp "$work/first" "$KAFKA_SECURE_DIR/registry.manifest"
mounts=()
for role in guild-consumer guild-outbox analytics collector publisher; do
    mounts+=(-v "$KAFKA_SECURE_DIR/registry-tls/${role}:/clients/${role}:ro")
done
docker run --rm -i --user "$(id -u):$(id -g)" --network "${project}_default" "${mounts[@]}" \
    "confluentinc/cp-schema-registry:${CONFLUENT_VERSION:-7.8.0}" bash < tests/integration/kafka/registry_rest.sh

[[ $(request subjects/sample/versions) == '[1]' ]]
[[ $(request subjects/sample/versions/1) == *"${registered:1:${#registered}-2},"* ]]
[[ $(request subjects/sample/versions -H 'Content-Type: application/vnd.schemaregistry.v1+json' -d "$schema") == "$registered" ]]
[[ $(request subjects/sample/versions) == '[1]' ]]

broker=("${compose[@]}" exec -T kafka-secure)
admin=(--bootstrap-server localhost:29092 --command-config /dev/shm/admin.properties)
"${broker[@]}" kafka-topics "${admin[@]}" --create --topic discord.guilddirectory.members.v1 --partitions 1 --replication-factor 1
docker run --rm -i --user "$(id -u):$(id -g)" --network "${project}_default" \
    -v "$KAFKA_SECURE_DIR/registry:/registry:ro" \
    "confluentinc/cp-kafka:${CONFLUENT_VERSION:-7.8.0}" bash < tests/integration/kafka/registry_client.sh

"${compose[@]}" logs > "$work/logs"
"${compose[@]}" config >> "$work/logs"
if grep -Fqf "$KAFKA_SECURE_DIR/registry/password" "$work/logs"; then
    echo "Registry credentials exposed" >&2
    exit 1
fi

"${compose[@]}" stop registry-envoy registry-secure
"${broker[@]}" kafka-configs "${admin[@]}" --alter --entity-type topics --entity-name _schemas --add-config cleanup.policy=delete
if bash docker_compose/schema_registry/provision.sh "${compose[@]}"; then
    exit 1
fi
