set -euo pipefail
umask 077
client=(--bootstrap-server "$KAFKA_BOOTSTRAP_SERVERS" --command-config "$KAFKA_COMMAND_CONFIG")
config=$(mktemp /dev/shm/scram.XXXXXX)
trap 'rm -f "$config"' EXIT

source "${BASH_SOURCE[0]%/*}/clients.sh"
roles=("${guild_clients[@]}")

if [[ $# -eq 1 && $1 == check-history ]]; then
    current=$(kafka-configs "${client[@]}" --describe --entity-type users --entity-name guild-history-worker)
    if [[ $current == *SCRAM-* ]]; then
        echo "History worker credentials already exist in Kafka. Restore the original client file." >&2
        exit 1
    fi
    exit 0
fi

if [[ $# -eq 1 && $1 == schema-registry ]]; then
    roles=(schema-registry)
elif [[ $# -eq 1 && $1 == topology ]]; then
    roles=(topology-reader topology-creator)
elif [[ $# -eq 1 && $1 == configurer ]]; then
    roles=(topology-configurer)
elif [[ $# -eq 1 && $1 == recovery ]]; then
    roles=(topology-recovery)
elif [[ $# -ne 0 ]]; then
    exit 1
fi

for role in "${roles[@]}"; do
    read -r username
    read -r password
    [[ $username == "KAFKA_SASL_USERNAME=$role" && $password =~ ^KAFKA_SASL_PASSWORD=[a-f0-9]{64}$ ]] || exit 1
    user=(--entity-type users --entity-name "$role")
    current=$(kafka-configs "${client[@]}" --describe "${user[@]}" </dev/null)
    if [[ $current == *SCRAM-SHA-512* ]]; then
        continue
    fi

    printf 'SCRAM-SHA-512=iterations=8192,password=%s\n' "${password#*=}" > "$config"
    if ! kafka-configs "${client[@]}" --alter "${user[@]}" --add-config-file "$config" </dev/null >/dev/null 2>&1; then
        echo "Failed to provision $role" >&2
        exit 1
    fi
done
