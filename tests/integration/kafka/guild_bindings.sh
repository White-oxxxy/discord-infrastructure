set -euo pipefail

broker=${1:?Test container required}
cluster=MkU3OEVBNTcwNTJENDM2Qk
client=(docker exec -i -e KAFKA_BOOTSTRAP_SERVERS=localhost:29092 "$broker")
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir -p "$work/docker_compose/kafka"
cp docker_compose/kafka/guild_{bindings,release}.sh "$work/docker_compose/kafka/"
cd "$work"
printf '[kafka]\nbootstrap_servers = ["localhost:29092"]\n' > base.toml
release() {
    bash docker_compose/kafka/guild_release.sh "$1" base.toml "${client[@]}"
}

if release q1Sh-9ENQ5G3bf7SrSK2Lg; then
    exit 1
fi
[[ ! -e .guild-bindings/manifest ]]
release "$cluster"
cp .guild-bindings/manifest original
[[ $(grep -c '^topic_id' .guild-bindings/release.*/config/consumer.toml) == 2 ]]
[[ $(grep -c '^topic_id' .guild-bindings/release.*/config/outbox.toml) == 4 ]]
release "$cluster"
cmp original .guild-bindings/manifest
topic=discord.collector.directory.v1
"${client[@]}" kafka-topics --bootstrap-server localhost:29092 --delete --topic "$topic"
if release "$cluster"; then
    exit 1
fi
cmp original .guild-bindings/manifest
[[ $(find .guild-bindings -name consumer.toml | wc -l) -eq 2 ]]
