set -euo pipefail
umask 077

cluster=${1:?Expected Kafka cluster ID is required}
base=${2:?Base Guild TOML is required}
shift 2
[[ -r $base && -f $base && $cluster =~ ^[a-zA-Z0-9_-]{22}$ ]] || exit 1
if grep -Eq '^[[:space:]]*\[+kafka\.topology' "$base"; then
    echo "Base configuration already contains bindings" >&2
    exit 1
fi

secure=false
root=.guild-bindings
if [[ ${1:-} == --secure ]]; then
    registry_address=$2
    shift 2
    secure=true
    root=${KAFKA_SECURE_DIR:-.kafka-secure}
    [[ -s $root/manifest && -s $root/clients/ca.pem ]] || exit 1
fi
mkdir -p "$root"
root=$(cd "$root" && pwd)
mkdir "$root/.lock" || exit 1
trap 'rmdir "$root/.lock"' EXIT
stage=$(mktemp -d "$root/.stage.XXXXXX")
trap 'rm -rf "$stage"; rmdir "$root/.lock"' EXIT
mode=provision
if [[ -e $root/manifest ]]; then
    mode=verify
fi

"$@" bash -s -- "$cluster" "$mode" < docker_compose/kafka/guild_bindings.sh > "$stage/manifest"
[[ $(head -1 "$stage/manifest") == "$cluster" ]]
[[ $(wc -l < "$stage/manifest") -eq 7 ]]
[[ $(tail -n +2 "$stage/manifest" | cut -d' ' -f2 | sort -u | wc -l) -eq 6 ]]

if [[ $mode == verify ]]; then
    cmp "$root/manifest" "$stage/manifest" || {
        echo "Binding drift detected. Refusing to replace existing identities." >&2
        exit 1
    }
else
    ln "$stage/manifest" "$root/manifest"
fi

for process in consumer outbox; do
    file="$stage/$process.toml"
    cat "$base" > "$file"
    if [[ $secure == true ]]; then
        tls="$root/registry-tls/guild-$process"
        cat >> "$file" <<TOML

[schema_registry]
url = "https://$registry_address"
auto_register = false
ssl_ca_location = '$tls/ca.pem'
ssl_certificate_location = '$tls/cert.pem'
ssl_key_location = '$tls/key.pem'
TOML
    fi
    printf '\n[kafka.topology]\ncluster_id = "%s"\n' "$cluster" >> "$file"
    while read -r topic id; do
        case "$process:$topic" in
            consumer:discord.collector.*|outbox:discord.guilddirectory.*)
                printf '\n[[kafka.topology.bindings]]\nlogical_name = "%s"\nphysical_name = "%s"\ntopic_id = "%s"\n' "$topic" "$topic" "$id" >> "$file"
                ;;
        esac
    done < "$stage/manifest"
done

if [[ $secure == true ]]; then
    cp "$base" "$stage/taskiq.toml"
fi

release=$(mktemp -d "$root/release.XXXXXX")
mv "$stage" "$release/config"
for file in "$release"/config/*.toml; do
    printf 'CONFIG_PATH=%s\n' "$file"
done
