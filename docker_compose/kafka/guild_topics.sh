set -euo pipefail

client=(--bootstrap-server "${KAFKA_BOOTSTRAP_SERVERS:-kafka:29092}")
if [[ -n ${KAFKA_COMMAND_CONFIG:-} ]]; then
    client+=(--command-config "$KAFKA_COMMAND_CONFIG")
fi

replicas=${GUILD_TASKIQ_REPLICAS:-1}
topics=(guild.taskiq.reassessment.v1 guild.taskiq.reevaluation.v1)
configs=(cleanup.policy=delete retention.ms=3600000 segment.ms=600000)
options=()
for config in "${configs[@]}"; do
    options+=(--config "$config")
done

for topic in "${topics[@]}"; do
    kafka-topics "${client[@]}" --create --if-not-exists --topic "$topic" \
        --partitions 1 --replication-factor "$replicas" "${options[@]}"

    description=$(kafka-topics "${client[@]}" --describe --topic "${topic//./\\.}")
    header=${description%%$'\n'*}
    echo "$header"

    fields=$(tr ',\t' '\n\n' <<< "${header/Configs: /}")
    for expected in "PartitionCount: 1" "ReplicationFactor: $replicas" "${configs[@]}"; do
        if ! grep -Fqx "$expected" <<< "$fields"; then
            echo "Unexpected configuration for $topic, expected $expected" >&2
            exit 1
        fi
    done
done
