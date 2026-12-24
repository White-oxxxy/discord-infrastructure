set -euo pipefail
umask 077
base=${1:?Base Guild TOML is required}
shift
root=$(cd "${KAFKA_SECURE_DIR:-.kafka-secure}" && pwd)
cluster=$(cat "$root/broker/cluster.id")
client=("$@" exec -T kafka-secure)
port=$("${client[@]}" printenv KAFKA_SECURE_PORT)
[[ $port =~ ^[0-9]{1,5}$ && $root != *"'"* && $root != *$'\n'* ]] || exit 1
address=$("$@" port registry-secure 8443)
[[ $address =~ ^127[.]0[.]0[.]1:[0-9]{1,5}$ ]]
[[ $(head -1 "$root/registry.manifest") == "$cluster" ]]
[[ -d $root/registry-tls ]]
bash docker_compose/schema_registry/certificates.sh
template=$(mktemp "$root/template.XXXXXX")
trap 'rm -f "$template"' EXIT

CA_FILE="$root/clients/ca.pem" awk -v port="$port" '
    /^[[:space:]]*\[/ {
        kafka = ($0 ~ /^[[:space:]]*\[(kafka|taskiq)\][[:space:]]*$/)
        registry = ($0 ~ /^[[:space:]]*\[schema_registry\][[:space:]]*$/)
        if (registry) sections++
    }
    registry && /^[[:space:]]*auto_register[[:space:]]*=[[:space:]]*false[[:space:]]*$/ { readonly_count++; next }
    registry && /^[[:space:]]*url[[:space:]]*=/ { urls++; next }
    registry && /^[[:space:]]*($|#|\[schema_registry\])/ { next }
    registry { exit 1 }
    kafka && /^[[:space:]]*bootstrap_servers[[:space:]]*=/ {
        print "bootstrap_servers = [\"127.0.0.1:" port "\"]"
        servers++
        next
    }
    kafka && /^[[:space:]]*security_protocol[[:space:]]*=[[:space:]]*"PLAINTEXT"[[:space:]]*$/ {
        print "security_protocol = \"SASL_SSL\""
        print "sasl_mechanism = \"SCRAM-SHA-512\""
        printf "ssl_ca_location = %c%s%c\n", 39, ENVIRON["CA_FILE"], 39
        security++
        next
    }
    kafka && /^[[:space:]]*(sasl_|ssl_)/ { exit 1 }
    { print }
    END { if (servers != 2 || security != 2 || sections != 1 || urls != 1 || readonly_count != 1) exit 1 }
' "$base" > "$template"

bash docker_compose/kafka/guild_release.sh "$cluster" "$template" --secure "$address" "${client[@]}"
