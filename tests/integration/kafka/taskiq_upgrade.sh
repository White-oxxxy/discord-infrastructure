set -euo pipefail

work=$1
shift
root=${KAFKA_SECURE_DIR:?}
cli=(bash docker_compose/kafka/secure/cli.sh)
broker=("$@" exec -T kafka-secure)
admin=(--bootstrap-server localhost:29092 --command-config /dev/shm/admin.properties)
review=guild.taskiq.reassessment.v1
second=guild.taskiq.reevaluation.v1
history=guild.taskiq.member-history.v1

mv "$root/clients/guild-history-worker.env" "$work/unused.env"
cp -R "$root/clients" "$work/previous-clients"

for topic in "$review" "$second"; do
    "${broker[@]}" kafka-topics "${admin[@]}" --create --topic "$topic" --partitions 1 \
        --replication-factor 1 --config retention.ms=3600000 --config segment.ms=600000
done
"${broker[@]}" kafka-console-producer --bootstrap-server localhost:29092 \
    --producer.config /dev/shm/admin.properties --topic "$second" --sync <<< original

"${cli[@]}" import-plan --initial --scope taskiq > "$work/previous"
jq -e --arg history "$history" '.missing == [$history] and .blocked == [] and .drift == []' "$work/previous" >/dev/null
"${cli[@]}" import --initial --scope taskiq --approve "$(jq -er .digest "$work/previous")" \
    --expect "$review=$(jq -er --arg name "$review" '.additions[$name]' "$work/previous")" \
    --expect "$second=$(jq -er --arg name "$second" '.additions[$name]' "$work/previous")" >/dev/null
cp "$root/taskiq.manifest" "$work/previous.manifest"

expect_incomplete_manifest() {
    if "${cli[@]}" "$@" > "$work/blocked" 2> "$work/error"; then
        exit 1
    fi
    grep -q 'Topology mismatch' "$work/error"
    [[ ! -s $work/blocked ]]
    cmp "$work/previous.manifest" "$root/taskiq.manifest"
}

expect_incomplete_manifest bootstrap --scope taskiq
expect_incomplete_manifest grants
expect_incomplete_manifest bindings --scope taskiq --worker history

"${cli[@]}" plan --scope taskiq > "$work/upgrade"
jq -e --arg history "$history" '.create == [$history] and .blocked == []' "$work/upgrade" >/dev/null
"${cli[@]}" apply --scope taskiq --approve "$(jq -er .digest "$work/upgrade")"
"${cli[@]}" verify --scope taskiq
"${cli[@]}" bindings --scope taskiq --worker history > "$work/history.toml"
grep -Fxq 'group_id = "discord-guild-taskiq-member-history-v1"' "$work/history.toml"
grep -Fxq 'name = "guild.taskiq.member-history.v1"' "$work/history.toml"
grep -Fxq 'partitions = 4' "$work/history.toml"
[[ $(grep -c '^topic_id' "$work/history.toml") == 1 ]]
head -3 "$root/taskiq.manifest" > "$work/preserved"
cmp "$work/previous.manifest" "$work/preserved"

bash docker_compose/kafka/secure/provision.sh "$@" > "$work/new-grants"
grep -Fxq 'KAFKA_SASL_USERNAME=guild-history-worker' "$root/clients/guild-history-worker.env"
for original in "$work"/previous-clients/*.env; do
    cmp "$original" "$root/clients/${original##*/}"
done
"${broker[@]}" kafka-get-offsets "${admin[@]}" --topic "$second" | grep -Fx "$second:0:1"

if "${broker[@]}" bash /opt/infra/secure/users.sh check-history 2>"$work/credentials-error"; then
    exit 1
fi
grep -q 'Restore the original client file' "$work/credentials-error"

"${cli[@]}" grants > "$work/routes"
grep -Fxq "history $history discord-guild-taskiq-member-history-v1" "$work/routes"
"${broker[@]}" kafka-acls "${admin[@]}" --add --resource-pattern-type prefixed \
    --allow-principal User:guild-worker --operation Read --topic guild.taskiq.member- >/dev/null
if "${broker[@]}" bash /opt/infra/secure/grants.sh < "$work/routes" > "$work/acl-output" 2> "$work/error"; then
    echo "Expected the existing prefix grant to block provisioning" >&2
    exit 1
fi
grep -q 'conflicting Taskiq ACLs' "$work/error" || { cat "$work/error" >&2; exit 1; }
if [[ -s $work/acl-output ]]; then
    cat "$work/acl-output" >&2
    exit 1
fi
