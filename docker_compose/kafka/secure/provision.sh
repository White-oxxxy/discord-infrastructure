set -euo pipefail
root=${KAFKA_SECURE_DIR:-.kafka-secure}
client=("$@" exec -T kafka-secure bash)
bash docker_compose/kafka/secure/topology.sh "$@"
cli=(bash docker_compose/kafka/secure/cli.sh)
"${cli[@]}" bootstrap
"${cli[@]}" bootstrap --scope taskiq
cat "$root"/clients/{guild-consumer,guild-outbox,guild-scheduler,guild-worker,guild-sender}.env |
    "${client[@]}" /opt/infra/secure/users.sh
"${cli[@]}" grants | "${client[@]}" /opt/infra/secure/grants.sh
