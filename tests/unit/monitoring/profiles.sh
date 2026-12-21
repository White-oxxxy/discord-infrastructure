set -euo pipefail

compose=(docker compose -f docker_compose/compose.yaml)

check_services() {
    local expected=$1
    shift
    local actual
    actual=$("${compose[@]}" "$@" config --services | sort | paste -sd ',' -)
    if [[ "$actual" != "$expected" ]]; then
        echo "Expected $expected, got $actual" >&2
        exit 1
    fi
}

check_services kafka,schema_registry
check_services kafka,schema_registry,vector --profile logging
check_services grafana,kafka,prometheus,schema_registry --profile monitoring
check_services grafana,kafka,prometheus,schema_registry,vector --profile logging --profile monitoring
