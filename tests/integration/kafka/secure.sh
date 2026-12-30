set -euo pipefail

source tests/fixtures/secure_mounts.sh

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

bash docker_compose/kafka/secure/init.sh 2>"$work/init.log"
if bash docker_compose/kafka/secure/init.sh; then
    exit 1
fi

prepare_broker_mount
"${compose[@]}" up -d --wait --wait-timeout 90 kafka-secure
bash docker_compose/kafka/secure/provision.sh "${compose[@]}"
cp "$KAFKA_SECURE_DIR/manifest" "$work/first"
cp "$KAFKA_SECURE_DIR/taskiq.manifest" "$work/first-taskiq"
cp -R "$KAFKA_SECURE_DIR/clients" "$work/first-clients"
"${compose[@]}" down
"${compose[@]}" up -d --wait --wait-timeout 90 kafka-secure
bash docker_compose/kafka/secure/provision.sh "${compose[@]}"
cmp "$work/first" "$KAFKA_SECURE_DIR/manifest"
cmp "$work/first-taskiq" "$KAFKA_SECURE_DIR/taskiq.manifest"
diff -qr "$work/first-clients" "$KAFKA_SECURE_DIR/clients"

bash docker_compose/schema_registry/provision.sh "${compose[@]}"
prepare_registry_mounts
"${compose[@]}" up -d --wait --wait-timeout 90 registry-envoy

printf '%s\n' '[schema_registry]' 'url = "http://localhost:8081"' 'auto_register = false' '[kafka]'  'security_protocol = "PLAINTEXT"' 'bootstrap_servers = ["localhost:9092"]' \
    '[taskiq]' 'security_protocol = "PLAINTEXT"' 'bootstrap_servers = ["localhost:9092"]' > "$work/base.toml"
bash docker_compose/kafka/secure/release.sh "$work/base.toml" "${compose[@]}"
for role in consumer outbox taskiq; do
    files=("$KAFKA_SECURE_DIR"/release.*/config/"$role.toml")
    [[ ${#files[@]} == 1 ]]
    file=${files[0]}
    uv run --locked python - "$file" "$role" <<'PYTHON'
import os
import sys
import tomllib
from pathlib import Path

path, role = sys.argv[1:]
config = tomllib.loads(Path(path).read_text())
root = Path(os.environ["KAFKA_SECURE_DIR"]).resolve()
for name in ("kafka", "taskiq"):
    settings = config[name]
    assert settings["security_protocol"] == "SASL_SSL"
    assert settings["sasl_mechanism"] == "SCRAM-SHA-512"
    assert settings["bootstrap_servers"] == ["127.0.0.1:" + os.environ["KAFKA_SECURE_PORT"]]
    assert settings["ssl_ca_location"] == str(root / "clients/ca.pem")
    assert not settings.keys() & {"sasl_username", "sasl_password"}
if role == "taskiq":
    assert "schema_registry" not in config
else:
    registry = config["schema_registry"]
    assert registry["url"] == "https://127.0.0.1:" + os.environ["REGISTRY_SECURE_PORT"]
    assert registry["ssl_certificate_location"] == str(root / "registry-tls" / f"guild-{role}" / "cert.pem")
    assert registry["auto_register"] is False
PYTHON
done
"${compose[@]}" exec -T kafka-secure kafka-console-producer --bootstrap-server localhost:29092 \
    --producer.config /dev/shm/admin.properties --topic discord.collector.directory.v1 --sync <<< observation
docker run --rm -i --user "$(id -u):$(id -g)" --network "secure-test-$$_default" \
    -v "$KAFKA_SECURE_DIR/clients:/clients:ro" \
    "confluentinc/cp-kafka:${CONFLUENT_VERSION:-7.8.0}" bash < tests/integration/kafka/secure_clients.sh
offsets=$("${compose[@]}" exec -T kafka-secure kafka-get-offsets --bootstrap-server localhost:29092 \
    --command-config /dev/shm/admin.properties --topic 'discord\..*')
for topic in discord.collector.directory.v1 discord.guilddirectory.members.v1; do
    grep -Fxq "$topic:0:1" <<< "$offsets"
done

"${compose[@]}" exec -T kafka-secure kafka-get-offsets --bootstrap-server localhost:29092 \
    --command-config /dev/shm/admin.properties --topic guild.taskiq.member-history.v1 |
    awk -F: '{count++; total+=$3} END {exit !(count == 4 && total == 2)}'
