set -euo pipefail
work=$(mktemp -d)
KAFKA_PORT=$(uv run --locked python -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1])')
export KAFKA_PORT
export KAFKA_CLUSTER_ID=MkU3OEVBNTcwNTJENDM2Qk
export KAFKA_LOG_TOPIC=custom.logs.v1
export KAFKA_DATA_VOLUME="topology-local-$$"
export KAFKA_DATA_EXTERNAL=false
export DISCORD_NETWORK="topology-local-$$"
export PYTHONPATH=$PWD
export UV_PROJECT=$PWD
compose=(docker compose -p "topology-local-$$" -f "$PWD/docker_compose/compose.yaml")
cleanup() {
    "${compose[@]}" down -v
    rm -rf "$work"
}
trap cleanup EXIT
wrapper="$PWD/docker_compose/kafka/local.sh"
ln -s "$PWD/config" "$work/config"
cd "$work"
"${compose[@]}" up -d --wait kafka
bash "$wrapper" taskiq "${compose[@]}"
grep -q '^guild.taskiq.member-history.v1 ' .kafka-state/taskiq.manifest
test "$(wc -l < .kafka-state/taskiq.manifest)" -eq 4
bash "$wrapper" vector "${compose[@]}"
grep -q '^custom.logs.v1 ' .kafka-state/vector.manifest
printf '[kafka]\nbootstrap_servers = ["localhost:9092"]\n' > base.toml
bash "$wrapper" release "$KAFKA_CLUSTER_ID" base.toml "${compose[@]}"
test "$(wc -l < .kafka-state/manifest)" -eq 7
