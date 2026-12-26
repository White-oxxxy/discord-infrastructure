set -euo pipefail
umask 077
root=$(cd "${KAFKA_SECURE_DIR:-.kafka-secure}" && pwd)
cluster=$(cat "$root/broker/cluster.id")
port=$("$@" exec -T kafka-secure printenv KAFKA_SECURE_PORT)
[[ $cluster =~ ^[a-zA-Z0-9_-]{22}$ && $port =~ ^[0-9]{1,5}$ ]]
client=("$@" exec -T kafka-secure)
[[ $("${client[@]}" cat /run/kafka/cluster.id) == "$cluster" ]]
directory="$root/topology"
mkdir -p "$directory"
work=$(mktemp -d "$directory/.stage.XXXXXX")
trap 'rm -rf "$work"' EXIT
sed -e "s/^cluster_id = .*/cluster_id = \"$cluster\"/" \
    -e "s/127.0.0.1:9092/127.0.0.1:$port/" -e 's/PLAINTEXT/SASL_SSL/' \
    config/kafka/environments/local.toml > "$work/admin.toml"
printf "ca_location = '%s/clients/ca.pem'\n" "$root" >> "$work/admin.toml"

uv run --locked python -m src.kafka validate --config config/kafka/environments/local.toml --names > "$work/topics"
uv run --locked python -m src.kafka validate --config config/kafka/environments/local.toml --scope taskiq --names >> "$work/topics"
if [[ -f $directory/topics ]]; then
    while read -r name; do
        grep -Fxq "$name" "$work/topics" || {
            echo "Review obsolete topology ACLs before removing a route" >&2
            exit 1
        }
    done < "$directory/topics"
fi

for role in reader creator; do
    if [[ ! -e $directory/$role.env ]]; then
        printf 'KAFKA_SASL_USERNAME=topology-%s\nKAFKA_SASL_PASSWORD=%s\n' "$role" "$(openssl rand -hex 32)" > "$work/$role.env"
        ln "$work/$role.env" "$directory/$role.env"
    fi
done
cat "$directory/reader.env" "$directory/creator.env" |
    "${client[@]}" bash /opt/infra/secure/users.sh topology
"${client[@]}" bash /opt/infra/secure/topology_grants.sh < "$work/topics"
mv "$work/topics" "$directory/topics"
mv "$work/admin.toml" "$directory/admin.toml"
