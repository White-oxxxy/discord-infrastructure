set -euo pipefail
client=(--bootstrap-server "$KAFKA_BOOTSTRAP_SERVERS" --command-config "$KAFKA_COMMAND_CONFIG")
topics=()
while read -r name; do
    [[ $name =~ ^(discord|guild\.taskiq)\.[a-z0-9._-]+\.v[0-9]+$ ]]
    topics+=(--topic "$name")
done
[[ ${#topics[@]} -gt 0 ]]

if [[ ${1:-} == configurer ]]; then
    kafka-acls "${client[@]}" --add --resource-pattern-type literal \
        --allow-principal User:topology-configurer --operation Describe \
        --operation DescribeConfigs --operation AlterConfigs "${topics[@]}"
    exit 0
fi

groups=(--group discord-guild-directory-v1)
for group in "$@"; do
    [[ $group =~ ^discord-guild-taskiq-[a-z0-9-]+-v[0-9]+$ ]]
    groups+=(--group "$group")
done
[[ ${#groups[@]} -gt 2 ]]

kafka-acls "${client[@]}" --add --resource-pattern-type literal \
    --allow-principal User:topology-reader --allow-principal User:topology-creator \
    --operation Describe --operation DescribeConfigs "${topics[@]}"
kafka-acls "${client[@]}" --add --resource-pattern-type literal \
    --allow-principal User:topology-creator --operation Create "${topics[@]}"

kafka-acls "${client[@]}" --add --resource-pattern-type literal \
    --allow-principal User:topology-reader --operation Describe "${groups[@]}"
