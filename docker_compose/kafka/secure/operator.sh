set -euo pipefail
umask 077
role=$1
shift
[[ $role == configurer || $role == recovery ]]

root=${KAFKA_SECURE_DIR:-.kafka-secure}
client=("$@" exec -T kafka-secure)
[[ $("${client[@]}" cat /run/kafka/cluster.id) == "$(cat "$root/broker/cluster.id")" ]]

directory="$root/topology"
[[ -s $directory/topics ]]
if [[ ! -e $directory/$role.env ]]; then
    stage=$(mktemp "$directory/.$role.XXXXXX")
    trap 'rm -f "$stage"' EXIT
    printf 'KAFKA_SASL_USERNAME=topology-%s\nKAFKA_SASL_PASSWORD=%s\n' "$role" "$(openssl rand -hex 32)" > "$stage"
    ln "$stage" "$directory/$role.env"
fi

"${client[@]}" bash /opt/infra/secure/users.sh "$role" < "$directory/$role.env"

if [[ $role == recovery ]]; then
    bash docker_compose/kafka/secure/cli.sh recovery-grants |
        "${client[@]}" bash /opt/infra/secure/grants.sh recovery
else
    "${client[@]}" bash /opt/infra/secure/topology_grants.sh configurer < "$directory/topics"
fi
