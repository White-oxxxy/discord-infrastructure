set -euo pipefail

work=$(mktemp -d)
export KAFKA_SECURE_DIR="$work/state"
export KAFKA_SECURE_PORT=${TEST_TOPOLOGY_PORT:-39183}
compose=(docker compose -p "topology-test-$$" -f docker_compose/kafka-secure.yaml --profile secure)

cleanup() {
    "${compose[@]}" down -v
    rm -rf "$work"
}

prepare_broker_mount() {
    local directory="$KAFKA_SECURE_DIR/broker"
    local image broker_uid
    image=$("${compose[@]}" config --images)
    broker_uid=$(docker run --rm --network none --entrypoint bash \
        --mount "type=bind,src=$directory,dst=/run/kafka,readonly" "$image" -ec '
            for file in /run/kafka/{ca.pem,cluster.id,server.p12,store.pass}; do
                if [[ ! -r $file ]]; then
                    id -u
                    break
                fi
            done
        ')

    [[ -n $broker_uid ]] || return 0
    [[ $broker_uid =~ ^[1-9][0-9]*$ ]]

    echo "Granting read access to temporary broker files for UID $broker_uid"
    setfacl -m "u:$broker_uid:--x" "$directory"
    setfacl -m "u:$broker_uid:r--" "$directory"/{ca.pem,cluster.id,server.p12,store.pass}
}

trap cleanup EXIT
bash docker_compose/kafka/secure/init.sh 2>"$work/init.log"
prepare_broker_mount

"${compose[@]}" up -d --wait --wait-timeout 90
bash docker_compose/kafka/secure/topology.sh "${compose[@]}" > "$work/grants"
cli=(bash docker_compose/kafka/secure/cli.sh)
"${cli[@]}" plan --initial > "$work/plan"
jq -e '.create | length == 6' "$work/plan" > /dev/null
"${cli[@]}" apply --initial --approve "$(jq -r .digest "$work/plan")"
"${cli[@]}" verify
"${cli[@]}" bindings > "$work/bindings"
cmp "$work/bindings" "$KAFKA_SECURE_DIR/manifest"
bash tests/integration/kafka/taskiq_upgrade.sh "$work" "${compose[@]}"
mv "$KAFKA_SECURE_DIR/taskiq.manifest" "$work/trusted"
"${cli[@]}" import-plan --initial --scope taskiq > "$work/import"
args=()
while read -r name identity; do
    if [[ -n $identity ]]; then args+=(--expect "$name=$identity"); fi
done < "$work/trusted"
"${cli[@]}" import --initial --scope taskiq --approve "$(jq -er .digest "$work/import")" "${args[@]}" > "$work/result"
cmp "$work/trusted" "$KAFKA_SECURE_DIR/taskiq.manifest"
"${cli[@]}" verify --scope taskiq

bash docker_compose/kafka/secure/operator.sh configurer "${compose[@]}" > "$work/config-grants"
cp -R config/kafka "$work/reduced"
sed -e 's/retention_ms = 3600000/retention_ms = 1800000/' \
    -e 's/segment_ms = 600000/segment_ms = 300000/' \
    -e '/^\[signals\]/a\
segment_bytes = 8388608
' config/kafka/profiles.toml > "$work/reduced/profiles.toml"
settings=(--scope taskiq --catalog "$work/reduced" --topic guild.taskiq.reassessment.v1)
"${cli[@]}" config-plan "${settings[@]}" > "$work/config-plan"
jq -e '.reductions | length == 3' "$work/config-plan" >/dev/null
digest=$(jq -er .digest "$work/config-plan")
"${cli[@]}" config-apply "${settings[@]}" --approve "$digest" --writers-paused > "$work/applied"
jq -e '.changes == {} and .blocked == []' "$work/applied" >/dev/null
if "${cli[@]}" config-apply "${settings[@]}" --approve "$digest" --writers-paused 2>"$work/stale"; then exit 1; fi
grep -q 'Blocked or stale' "$work/stale"
"${cli[@]}" config-plan --scope taskiq --topic guild.taskiq.reevaluation.v1 | jq -e '.changes == {}' > /dev/null

group=discord-guild-directory-v1
topic=discord.collector.directory.v1
if "${cli[@]}" lag --group "$group" --topic "$topic" > "$work/empty"; then exit 1; fi
jq -e 'all(.partitions[]; .status == "missing")' "$work/empty" >/dev/null

if "${cli[@]}" lag --group outside --topic "$topic" 2>"$work/denied-group"; then exit 1; fi
grep -q GROUP_AUTHORIZATION_FAILED "$work/denied-group"

bash docker_compose/kafka/secure/operator.sh recovery "${compose[@]}" > "$work/recovery-grants"
source tests/integration/kafka/group_init.sh
check_group_initialization "$work" "${cli[@]}"

TEST_TOPOLOGY_ROOT="$KAFKA_SECURE_DIR/topology" uv run --locked pytest -q tests/integration/kafka/test_topology_acl.py --tb=short

"${cli[@]}" lag --group "$group" --topic "$topic" > "$work/healthy"
jq -e '.partitions[0].committed == 0' "$work/healthy" >/dev/null

"${compose[@]}" exec -T kafka-secure bash -c '
    kafka-consumer-groups --bootstrap-server "$KAFKA_BOOTSTRAP_SERVERS" \
        --command-config "$KAFKA_COMMAND_CONFIG" --group "$1" --delete-offsets --topic "$2"
' bash "$group" "$topic"

recovery=(--group "$group" --topic "$topic" --partition 0 --checkpoint "$work/healthy")
"${cli[@]}" recovery-plan "${recovery[@]}" > "$work/restore"
"${cli[@]}" recover "${recovery[@]}" --consumers-stopped \
    --approve "$(jq -er .digest "$work/restore")" > "$work/restored"
cmp "$work/healthy" "$work/restored"

cp -R config/kafka "$work/catalog"
echo '"discord.collector.messages.v1" = "observations"' >> "$work/catalog/topics.toml"
if "${cli[@]}" plan --catalog "$work/catalog" > "$work/denied" 2> "$work/error"; then
    exit 1
fi
grep -q TOPIC_AUTHORIZATION_FAILED "$work/error"
[[ ! -s $work/denied ]]
cp "$KAFKA_SECURE_DIR/manifest" "$KAFKA_SECURE_DIR/topology/manifest"
if "${cli[@]}" verify 2> "$work/owner"; then
    exit 1
fi
grep -q 'Competing Kafka manifests' "$work/owner"
cmp "$work/bindings" "$KAFKA_SECURE_DIR/manifest"
