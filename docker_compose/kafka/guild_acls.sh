set -euo pipefail

scheduler=${GUILD_TASKIQ_SCHEDULER_PRINCIPAL:?}
sender=${GUILD_TASKIQ_SENDER_PRINCIPAL:?}
worker=${GUILD_TASKIQ_WORKER_PRINCIPAL:?}
projector=${GUILD_TASKIQ_HISTORY_PRINCIPAL:?}

principals=("$scheduler" "$sender" "$worker" "$projector")
for principal in "${principals[@]}"; do
    if [[ ! $principal =~ ^User:[a-zA-Z0-9._-]+$ || $principal == User:ANONYMOUS ]]; then
        echo "Expected a named Kafka user" >&2
        exit 1
    fi
done

if [[ $(printf '%s\n' "${principals[@]}" | sort -u | wc -l) -ne 4 ]]; then
    echo "Taskiq processes require distinct principals" >&2
    exit 1
fi

client=(--bootstrap-server "${KAFKA_BOOTSTRAP_SERVERS:?}")
if [[ -n ${KAFKA_COMMAND_CONFIG:-} ]]; then
    client+=(--command-config "$KAFKA_COMMAND_CONFIG")
fi

reviews=()
history=()

while (( $# )); do
    [[ $# -ge 3 ]]
    role=$1
    topic=$2
    group=$3
    shift 3

    [[ $topic =~ ^guild\.taskiq\.[a-z0-9-]+\.v[0-9]+$ ]]
    [[ $group =~ ^discord-guild-taskiq-[a-z0-9-]+-v[0-9]+$ ]]

    case "$role:$topic" in
        review:guild.taskiq.reassessment.*|review:guild.taskiq.reevaluation.*)
            [[ $group == discord-guild-taskiq-review-* && $group == "${review_group:-$group}" ]]
            reviews+=(--topic "$topic")
            review_group=$group
            ;;
        history:guild.taskiq.member-history.*)
            [[ $group == discord-guild-taskiq-member-history-* ]]
            history+=(--topic "$topic")
            history_group=$group
            ;;
        *) echo "Unexpected Taskiq route" >&2; exit 1 ;;
    esac
done

[[ ${#reviews[@]} -eq 4 && ${reviews[1]} != "${reviews[3]}" && ${#history[@]} -eq 2 ]]

check_isolation() {
    local reader=$1 other=$2 rules line
    shift 2
    rules=$(kafka-acls "${client[@]}" --list --resource-pattern-type match "$@")

    while read -r line; do
        case "$line" in
            *"principal=User:*,"*) ;;
            *"principal=$other,"*)
                [[ $line == *"permissionType=DENY"* ]] && continue
                ;;
            *"principal=$reader,"*)
                if [[ $line == *"permissionType=ALLOW"* && ($line == *"operation=READ,"* || $line == *"operation=DESCRIBE,"*) ]]; then
                    continue
                fi
                ;;
            *"principal=$scheduler,"*|*"principal=$sender,"*)
                if [[ $line == *"permissionType=ALLOW"* && ($line == *"operation=WRITE,"* || $line == *"operation=DESCRIBE,"*) ]]; then
                    continue
                fi
                ;;
            *) continue ;;
        esac

        echo "Review conflicting Taskiq ACLs before granting access to $reader" >&2
        exit 1
    done <<< "$rules"
}

check_isolation "$worker" "$projector" "${reviews[@]}" --group "$review_group"
check_isolation "$projector" "$worker" "${history[@]}" --group "$history_group"

grant_worker() {
    local principal=$1 group=$2
    shift 2
    kafka-acls "${client[@]}" --add --resource-pattern-type literal --allow-principal "$principal" \
        --operation Describe --operation Read "$@"
    kafka-acls "${client[@]}" --add --resource-pattern-type literal --allow-principal "$principal" \
        --operation Read --group "$group"
}

kafka-acls "${client[@]}" --add --resource-pattern-type literal \
    --allow-principal "$scheduler" --allow-principal "$sender" \
    --operation Describe --operation Write "${reviews[@]}" "${history[@]}"

grant_worker "$worker" "$review_group" "${reviews[@]}"
grant_worker "$projector" "$history_group" "${history[@]}"
