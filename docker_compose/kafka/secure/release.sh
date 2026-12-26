set -euo pipefail
base=${1:?Expected Guild template}
shift
root=${KAFKA_SECURE_DIR:-.kafka-secure}
address=$("$@" port registry-secure 8443)
[[ $address =~ ^127[.]0[.]0[.]1:[0-9]{1,5}$ ]]
[[ $(head -1 "$root/registry.manifest") == "$(cat "$root/broker/cluster.id")" ]]
[[ -d $root/registry-tls ]]
bash docker_compose/schema_registry/certificates.sh
exec bash docker_compose/kafka/secure/cli.sh release --base "$base" --registry "$address"
