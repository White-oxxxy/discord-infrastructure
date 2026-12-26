set -euo pipefail

: "${KAFKA_BOOTSTRAP_SERVERS:?}"
: "${GUILD_TASKIQ_SCHEDULER_PRINCIPAL:?}"
: "${GUILD_TASKIQ_WORKER_PRINCIPAL:?}"

if [[ "$GUILD_TASKIQ_SCHEDULER_PRINCIPAL" == "$GUILD_TASKIQ_WORKER_PRINCIPAL" ]]; then
    echo "Scheduler and worker require distinct principals" >&2
    exit 1
fi

for principal in "$GUILD_TASKIQ_SCHEDULER_PRINCIPAL" "$GUILD_TASKIQ_WORKER_PRINCIPAL"; do
    if [[ ! "$principal" =~ ^User:[a-zA-Z0-9._-]+$ || "$principal" == User:ANONYMOUS ]]; then
        echo "Expected a named Kafka user" >&2
        exit 1
    fi
done

client=(--bootstrap-server "$KAFKA_BOOTSTRAP_SERVERS")
if [[ -n ${KAFKA_COMMAND_CONFIG:-} ]]; then
    client+=(--command-config "$KAFKA_COMMAND_CONFIG")
fi

topics=()
for name in "$@"; do
    [[ $name =~ ^guild[.]taskiq[.][a-z0-9._-]+$ ]]
    topics+=(--topic "$name")
done
[[ ${#topics[@]} -gt 0 ]]

if [[ ${GUILD_TASKIQ_SENDER_PRINCIPAL:-} == User:guild-sender ]]; then
    kafka-acls "${client[@]}" --add --allow-principal "$GUILD_TASKIQ_SENDER_PRINCIPAL" \
        --operation Describe --operation Write "${topics[@]}"
fi

kafka-acls "${client[@]}" --add --allow-principal "$GUILD_TASKIQ_SCHEDULER_PRINCIPAL" \
    --operation Describe --operation Write "${topics[@]}"
kafka-acls "${client[@]}" --add --allow-principal "$GUILD_TASKIQ_WORKER_PRINCIPAL" \
    --operation Describe --operation Read "${topics[@]}"
kafka-acls "${client[@]}" --add --allow-principal "$GUILD_TASKIQ_WORKER_PRINCIPAL" \
    --operation Read --group discord-guild-taskiq-review-v1
