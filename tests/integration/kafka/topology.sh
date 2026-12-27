set -euo pipefail
work=$(mktemp -d)
broker=
cleanup() {
    if [[ -n $broker ]]; then docker rm -fv "$broker" > /dev/null; fi
    rm -rf "$work"
}
trap cleanup EXIT
port=$(uv run --locked python -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1])')
broker=$(docker run --rm -d -p "127.0.0.1:$port:9092" \
    -e CLUSTER_ID=MkU3OEVBNTcwNTJENDM2Qk \
    -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
    -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:29093 \
    -e KAFKA_LISTENERS=INTERNAL://:29092,CONTROLLER://:29093,CLIENT://:9092 \
    -e "KAFKA_ADVERTISED_LISTENERS=INTERNAL://localhost:29092,CLIENT://127.0.0.1:$port" \
    -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=INTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT,CLIENT:PLAINTEXT \
    -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
    -e KAFKA_INTER_BROKER_LISTENER_NAME=INTERNAL \
    -e KAFKA_AUTO_CREATE_TOPICS_ENABLE=false \
    -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
    "confluentinc/cp-kafka:${CONFLUENT_VERSION:-7.8.0}")
for attempt in {1..60}; do
    if docker logs "$broker" 2>&1 | grep 'Kafka Server started' >/dev/null; then break; fi
    if [[ $attempt == 60 ]]; then exit 1; fi
    sleep 1
done

cp -R config/kafka "$work/catalog"
sed "s/127.0.0.1:9092/127.0.0.1:$port/" config/kafka/environments/local.toml > "$work/env.toml"
run_cli() {
    uv run --locked python -m src.kafka --catalog "$work/catalog" --config "$work/env.toml" --manifest "$work/manifest" "$@"
}

run_cli plan --initial > "$work/plan"
jq -e '.create | length == 6' "$work/plan" > /dev/null
run_cli apply --initial --approve "$(jq -r .digest "$work/plan")"
run_cli verify
run_cli bindings > "$work/original"
cmp "$work/original" "$work/manifest"
source tests/integration/kafka/group_init.sh
check_group_initialization "$work" run_cli

echo '"discord.collector.messages.v1" = "observations"' >> "$work/catalog/topics.toml"
run_cli plan > "$work/plan"
jq -e '.create == ["discord.collector.messages.v1"]' "$work/plan" > /dev/null
run_cli apply --approve "$(jq -r .digest "$work/plan")"
head -7 "$work/manifest" > "$work/previous"
cmp "$work/original" "$work/previous"
run_cli verify
run_cli plan > "$work/plan"
jq -e '.create == [] and .blocked == []' "$work/plan" > /dev/null
run_cli apply --approve "$(jq -r .digest "$work/plan")"

topic=analytics.logs.v1
admin=(docker exec "$broker" kafka-topics --bootstrap-server localhost:29092)
"${admin[@]}" --create --topic "$topic" --partitions 1 --replication-factor 1 --config retention.ms=172800000 --config segment.ms=3600000
"${admin[@]}" --describe --topic "$topic" > "$work/topic-before"
identity=$(awk '$3=="TopicId:" {print $4}' "$work/topic-before")

TEST_IMPORT_PORT="$port" TEST_IMPORT_STAGE=before uv run --locked pytest -q tests/integration/kafka/test_import.py
run_cli import-plan --scope vector --initial > "$work/import-plan"
jq -e '.drift | any(contains("retention.ms"))' "$work/import-plan" >/dev/null
run_cli import --scope vector --initial --approve "$(jq -er .digest "$work/import-plan")" \
    --expect "$topic=$identity" > "$work/import-result"

grep -Fxq "$topic $identity" "$work/vector.manifest"
"${admin[@]}" --describe --topic "$topic" > "$work/topic-after"
cmp "$work/topic-before" "$work/topic-after"
if run_cli verify --scope vector 2>"$work/drift"; then exit 1; fi
grep -q 'Topology mismatch' "$work/drift"
TEST_IMPORT_PORT="$port" TEST_IMPORT_STAGE=after uv run --locked pytest -q tests/integration/kafka/test_import.py

if run_cli config-plan --scope vector --topic "$topic" > "$work/blocked"; then exit 1; fi
jq -e '.offsets["0"] == {"earliest":0,"latest":2} and (.blocked | length > 0)' "$work/blocked" >/dev/null
if run_cli config-apply --scope vector --topic "$topic" --approve "$(jq -er .digest "$work/blocked")" \
    --writers-paused --capacity-checked 2>"$work/error"; then exit 1; fi
grep -q 'Blocked or stale' "$work/error"
"${admin[@]}" --describe --topic "$topic" > "$work/unchanged"
cmp "$work/topic-before" "$work/unchanged"

sed 's/retention_ms = 86400000/retention_ms = 259200000/' "$work/catalog/profiles.toml" > "$work/profile"
mv "$work/profile" "$work/catalog/profiles.toml"
run_cli config-plan --scope vector --topic "$topic" > "$work/increase"
run_cli config-apply --scope vector --topic "$topic" --approve "$(jq -er .digest "$work/increase")" --capacity-checked
run_cli verify --scope vector
TEST_IMPORT_PORT="$port" TEST_IMPORT_STAGE=after uv run --locked pytest -q tests/integration/kafka/test_import.py

inspect=(--scope vector --group import-check --topic "$topic")
run_cli lag "${inspect[@]}" > "$work/healthy"
jq -e '.partitions[0] | .committed == 1 and .lag == 1' "$work/healthy" >/dev/null

docker exec "$broker" kafka-consumer-groups --bootstrap-server localhost:29092 \
    --group import-check --delete-offsets --topic "$topic"
if run_cli lag "${inspect[@]}" > "$work/missing"; then exit 1; fi
jq -e '.partitions[0].status == "missing"' "$work/missing" >/dev/null

recovery=("${inspect[@]}" --checkpoint "$work/healthy" --partition 0)
run_cli recovery-plan "${recovery[@]}" > "$work/restore"
digest=$(jq -er .digest "$work/restore")
run_cli recover "${recovery[@]}" --consumers-stopped --approve "$digest" > "$work/restored"
cmp "$work/healthy" "$work/restored"
if run_cli recover "${recovery[@]}" --consumers-stopped --approve "$digest" 2>"$work/error"; then exit 1; fi
grep -q 'Blocked or stale' "$work/error"
TEST_IMPORT_PORT="$port" TEST_IMPORT_STAGE=after uv run --locked pytest -q tests/integration/kafka/test_import.py

docker exec -i "$broker" kafka-delete-records --bootstrap-server localhost:29092 \
    --offset-json-file /dev/stdin <<< '{"partitions":[{"topic":"analytics.logs.v1","partition":0,"offset":2}],"version":1}'
if run_cli lag "${inspect[@]}" > "$work/expired"; then exit 1; fi
jq -e '.partitions[0] | .status == "expired" and .committed == 1 and .earliest == 2' "$work/expired" >/dev/null
if run_cli recovery-plan "${recovery[@]}" > "$work/gap"; then exit 1; fi
jq -e '.blocked | any(contains("Unavailable offsets [1, 2)"))' "$work/gap" >/dev/null
