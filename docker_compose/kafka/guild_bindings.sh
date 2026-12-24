set -euo pipefail

expected=${1:?Expected Kafka cluster ID is required}
mode=${2:?Binding mode is required}
client=(--bootstrap-server "${KAFKA_BOOTSTRAP_SERVERS:-kafka:29092}")
if [[ -n ${KAFKA_COMMAND_CONFIG:-} ]]; then
    client+=(--command-config "$KAFKA_COMMAND_CONFIG")
fi

status=$(kafka-metadata-quorum "${client[@]}" describe --status)
actual=$(awk '$1 == "ClusterId:" {print $2}' <<< "$status")
if [[ ! $actual =~ ^[A-Za-z0-9_-]{22}$ || $actual != "$expected" ]]; then
    echo "Unexpected Kafka cluster ID" >&2
    exit 1
fi

topics=(
    discord.collector.directory.v1
    discord.collector.coverage.v1
    discord.guilddirectory.channels.v1
    discord.guilddirectory.members.v1
    discord.guilddirectory.profiles.v1
    discord.guilddirectory.roles.v1
)

if [[ $mode == provision ]]; then
    for topic in "${topics[@]}"; do
        kafka-topics "${client[@]}" --create --if-not-exists --topic "$topic" \
            --partitions 1 --replication-factor 1 --config cleanup.policy=delete >&2
    done
elif [[ $mode != verify ]]; then
    exit 1
fi

descriptions=$(kafka-topics "${client[@]}" --describe)
printf '%s\n' "$actual"
for topic in "${topics[@]}"; do
    id=$(awk -v topic="$topic" '$1=="Topic:" && $2==topic && $3=="TopicId:" && $5=="PartitionCount:" && $6==1 && $7=="ReplicationFactor:" && $8==1 && /cleanup.policy=delete(,|$)/ {print $4}' <<< "$descriptions")
    if [[ ! $id =~ ^[a-zA-Z0-9_-]{21}[AQgw]$ || $id == AAAAAAAAAAAAAAAAAAAAAA ]]; then
        echo "Missing or incompatible topic: $topic" >&2
        exit 1
    fi
    printf '%s %s\n' "$topic" "$id"
done
