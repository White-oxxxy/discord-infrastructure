set -euo pipefail
client=(--bootstrap-server "$KAFKA_BOOTSTRAP_SERVERS" --command-config "$KAFKA_COMMAND_CONFIG")
incoming=()
outgoing=()
read -r cluster
[[ $cluster == "$(cat /run/kafka/cluster.id)" ]]
while read -r topic id; do
    case "$topic" in
        discord.collector.directory.v1|discord.collector.coverage.v1) incoming+=(--topic "$topic") ;;
        discord.guilddirectory.channels.v1|discord.guilddirectory.members.v1|discord.guilddirectory.profiles.v1|discord.guilddirectory.roles.v1) outgoing+=(--topic "$topic") ;;
        *) exit 1 ;;
    esac
done
[[ ${#incoming[@]} == 4 && ${#outgoing[@]} == 8 ]]

grant() {
    local role=$1
    shift
    kafka-acls "${client[@]}" --add --allow-principal "User:$role" "$@"
}

grant guild-consumer --operation Describe --operation Read "${incoming[@]}"
grant guild-consumer --operation Read --group discord-guild-directory-v1
grant guild-outbox --operation Describe --operation Write "${outgoing[@]}"
grant guild-sender --operation Describe --operation Write \
    --topic guild.taskiq.reassessment.v1 --topic guild.taskiq.reevaluation.v1
GUILD_TASKIQ_SCHEDULER_PRINCIPAL=User:guild-scheduler \
GUILD_TASKIQ_WORKER_PRINCIPAL=User:guild-worker bash /opt/infra/guild_acls.sh
