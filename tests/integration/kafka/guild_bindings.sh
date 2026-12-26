set -euo pipefail

broker=${1:?Test container required}
cluster=MkU3OEVBNTcwNTJENDM2Qk
client=(docker exec -i -e KAFKA_BOOTSTRAP_SERVERS=localhost:29092 "$broker")
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
port=$2
printf '[kafka]\nbootstrap_servers = ["localhost:29092"]\n' > "$work/base.toml"
release() {
    uv run --locked python -m src.kafka release --cluster "$1" --local-port "$port" \
        --manifest "$work/manifest" --base "$work/base.toml"
}

if release q1Sh-9ENQ5G3bf7SrSK2Lg; then
    exit 1
fi
[[ ! -e "$work"/manifest ]]
release "$cluster"
cp "$work"/manifest "$work/original"
[[ $(grep -c '^topic_id' "$work"/release.*/config/consumer.toml) == 2 ]]
[[ $(grep -c '^topic_id' "$work"/release.*/config/outbox.toml) == 4 ]]
release "$cluster"
cmp "$work/original" "$work"/manifest
topic=discord.collector.directory.v1
"${client[@]}" kafka-topics --bootstrap-server localhost:29092 --delete --topic "$topic"
if release "$cluster"; then
    exit 1
fi
cmp "$work/original" "$work"/manifest
[[ $(find "$work" -name consumer.toml | wc -l) -eq 2 ]]
