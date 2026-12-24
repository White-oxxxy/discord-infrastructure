set -euo pipefail
umask 077
root=${KAFKA_SECURE_DIR:-.kafka-secure}
cluster=$(cat "$root/broker/cluster.id")
[[ $cluster =~ ^[a-zA-Z0-9_-]{22}$ ]]
mkdir "$root/registry.lock"
stage=$(mktemp -d "$root/.registry.XXXXXX")
trap 'rm -rf "$stage"; rmdir "$root/registry.lock"' EXIT
if [[ ! -e $root/registry ]]; then
    [[ ! -e $root/registry.manifest ]] || exit 1
    mkdir "$stage/registry"
    openssl rand -hex 32 > "$stage/registry/password"
    cp "$root/clients/ca.pem" "$stage/registry/ca.pem"
    mv "$stage/registry" "$root/registry"
fi
cmp "$root/clients/ca.pem" "$root/registry/ca.pem"
password=$(cat "$root/registry/password")
[[ $password =~ ^[0-9a-f]{64}$ ]]
client=("$@" exec -T kafka-secure bash)
mode=provision
if [[ -f $root/registry.manifest ]]; then
    mode=verify
fi
"${client[@]}" /opt/infra/secure/registry.sh "$cluster" "$mode" > "$stage/manifest"
if [[ $mode == verify ]]; then
    cmp "$stage/manifest" "$root/registry.manifest"
else
    ln "$stage/manifest" "$root/registry.manifest"
fi
printf 'KAFKA_SASL_USERNAME=schema-registry\nKAFKA_SASL_PASSWORD=%s\n' "$password" |
    "${client[@]}" /opt/infra/secure/users.sh schema-registry
"${client[@]}" /opt/infra/secure/registry.sh "$cluster" grant
bash docker_compose/schema_registry/certificates.sh
