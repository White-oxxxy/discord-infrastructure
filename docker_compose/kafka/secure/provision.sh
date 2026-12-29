set -euo pipefail
umask 077
root=${KAFKA_SECURE_DIR:-.kafka-secure}
client=("$@" exec -T kafka-secure bash)
source docker_compose/kafka/secure/clients.sh

bash docker_compose/kafka/secure/topology.sh "$@"
cli=(bash docker_compose/kafka/secure/cli.sh)
"${cli[@]}" bootstrap
"${cli[@]}" bootstrap --scope taskiq

work=$(mktemp -d "$root/.provision.XXXXXX")
trap 'rm -rf "$work"' EXIT
"${cli[@]}" grants > "$work/grants"

if [[ ! -e $root/clients/guild-history-worker.env ]]; then
    "${client[@]}" /opt/infra/secure/users.sh check-history </dev/null
    create_client "$work" guild-history-worker
    ln "$work/guild-history-worker.env" "$root/clients/guild-history-worker.env"
fi

for name in "${guild_clients[@]}"; do
    cat "$root/clients/$name.env"
done | "${client[@]}" /opt/infra/secure/users.sh

"${client[@]}" /opt/infra/secure/grants.sh < "$work/grants"
