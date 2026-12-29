set -euo pipefail

client=(--bootstrap-server "$KAFKA_BOOTSTRAP_SERVERS" --command-config "$KAFKA_COMMAND_CONFIG")
incoming=()
outgoing=()
signals=()

read -r cluster
[[ $cluster == "$(cat /run/kafka/cluster.id)" ]]

while read -r role topic group extra; do
    [[ -z $extra && $topic =~ ^[a-z0-9._-]+$ ]]

    case "$role:$topic" in
        consumer:discord.collector.*)
            [[ -z $group ]]
            incoming+=(--topic "$topic")
            ;;
        outbox:discord.guilddirectory.*)
            [[ -z $group ]]
            outgoing+=(--topic "$topic")
            ;;
        review:guild.taskiq.*|history:guild.taskiq.*)
            signals+=("$role" "$topic" "$group")
            ;;
        *) exit 1 ;;
    esac
done
[[ ${#incoming[@]} -gt 0 ]]

grant() {
    local role=$1
    shift
    kafka-acls "${client[@]}" --add --resource-pattern-type literal --allow-principal "User:$role" "$@"
}

if [[ ${1:-} == recovery ]]; then
    [[ ${#outgoing[@]} -eq 0 && ${#signals[@]} -eq 0 ]]
    grant topology-recovery --operation DescribeConfigs --operation Read "${incoming[@]}"
    grant topology-recovery --operation Read --group discord-guild-directory-v1
    exit 0
fi

[[ $# -eq 0 && ${#outgoing[@]} -gt 0 && ${#signals[@]} -gt 0 ]]

GUILD_TASKIQ_SENDER_PRINCIPAL=User:guild-sender \
GUILD_TASKIQ_SCHEDULER_PRINCIPAL=User:guild-scheduler \
GUILD_TASKIQ_WORKER_PRINCIPAL=User:guild-worker \
GUILD_TASKIQ_HISTORY_PRINCIPAL=User:guild-history-worker \
    bash /opt/infra/guild_acls.sh "${signals[@]}"

grant guild-consumer --operation Describe --operation Read "${incoming[@]}"
grant guild-consumer --operation Read --group discord-guild-directory-v1
grant guild-outbox --operation Describe --operation Write "${outgoing[@]}"
