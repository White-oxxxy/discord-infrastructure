set -euo pipefail

check_services() {
    local file=$1 expected=$2 actual
    shift 2

    actual=$(docker compose -f "docker_compose/$file.yaml" "$@" config --services | sort | paste -sd ',' -)
    if [[ "$actual" != "$expected" ]]; then
        echo "$file: expected $expected, got $actual" >&2
        exit 1
    fi
}

check_services compose kafka,schema_registry
check_services compose kafka,schema_registry,vector --profile logging
check_services compose grafana,kafka,prometheus,schema_registry --profile monitoring
check_services compose grafana,kafka,prometheus,schema_registry,vector --profile logging --profile monitoring

check_services kafka-secure kafka-secure --profile secure
check_services schema_registry-secure kafka-secure,registry-envoy,registry-secure --profile secure

docker compose -f docker_compose/schema_registry-secure.yaml --profile secure config --format json |
    jq -e '
        .services["registry-secure"]
        | any(.volumes[]; .target == "/run/registry" and .read_only)
        and any(.ports[]; .target == 8443 and .host_ip == "127.0.0.1")
        and all(.ports[]; .target != 8081)
        and (tostring | test("ca[.]key|/broker|/clients|PASSWORD") | not)
    ' >/dev/null
