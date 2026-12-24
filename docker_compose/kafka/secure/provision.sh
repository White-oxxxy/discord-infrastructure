set -euo pipefail
umask 077
root=${KAFKA_SECURE_DIR:-.kafka-secure}
cluster=$(cat "$root/broker/cluster.id")
client=("$@" exec -T kafka-secure bash)
manifest=$(mktemp "$root/manifest.XXXXXX")
trap 'rm -f "$manifest"' EXIT

mode=provision
if [[ -f $root/manifest ]]; then
    mode=verify
fi
"${client[@]}" /opt/infra/guild_bindings.sh "$cluster" "$mode" > "$manifest"
if [[ $mode == verify ]]; then
    cmp "$manifest" "$root/manifest"
else
    ln "$manifest" "$root/manifest"
fi

"${client[@]}" /opt/infra/guild_topics.sh
cat "$root"/clients/{guild-consumer,guild-outbox,guild-scheduler,guild-worker,guild-sender}.env |
    "${client[@]}" /opt/infra/secure/users.sh
"${client[@]}" /opt/infra/secure/grants.sh < "$manifest"
