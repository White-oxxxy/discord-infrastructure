local_env := if path_exists(".env") == "true" { " --env-file .env" } else { "" }
dev_env := if path_exists(".dev.env") == "true" { " --env-file .dev.env" } else { "" }
compose := "docker compose" + dev_env + local_env
infra := compose + " -f docker_compose/compose.yaml"

default:
    @just --list

test: && _unit-checks _integration-checks
    uv run --locked pytest --cov=src

unit: && _unit-checks
    uv run --locked pytest tests/unit

contract:
    uv run --locked pytest tests/contract

integration: && _integration-checks
    uv run --locked pytest tests/integration/archive

_unit-checks:
    bash tests/unit/kafka/secure.sh
    bash tests/unit/kafka/registry.sh
    bash tests/unit/contracts/deployments.sh
    bash tests/unit/contracts/publication.sh
    bash tests/unit/contracts/rollout.sh

_integration-checks: integration-compose integration-vector _integration-services

integration-compose:
    bash tests/integration/compose/profiles.sh

[script('bash', '-eu')]
integration-vector:
    set -o pipefail
    export KAFKA_BOOTSTRAP_SERVERS=kafka:29092 KAFKA_LOG_TOPIC=analytics.logs.v1

    if command -v vector >/dev/null; then
        vector test docker_compose/vector/stdin.yaml docker_compose/vector/config.yaml \
            tests/integration/vector/service_logs.yaml
    else
        image=$({{ compose }} -f docker_compose/vector.yaml --profile logging config --format json |
            jq -er '.services.vector.image')
        docker run --rm --network none -e KAFKA_BOOTSTRAP_SERVERS -e KAFKA_LOG_TOPIC \
            -v "$PWD/docker_compose/vector:/etc/vector:ro" -v "$PWD/tests/integration/vector:/tests:ro" \
            "$image" test /etc/vector/stdin.yaml /etc/vector/config.yaml /tests/service_logs.yaml
    fi

[parallel]
_integration-services: _integration-kafka _integration-monitoring

_integration-kafka:
    bash tests/integration/kafka/compose.sh
    bash tests/integration/kafka/topology.sh
    bash tests/integration/kafka/guild_topics.sh

_integration-monitoring:
    bash tests/integration/monitoring/stack.sh

up: && guild-topics
    {{ infra }} up -d --wait

down:
    {{ infra }} --profile logging --profile monitoring down

ps:
    {{ infra }} --profile logging --profile monitoring ps -a

logs $service="":
    {{ infra }} --profile logging --profile monitoring logs --tail=100 -f ${service:+"$service"}

kafka: && guild-topics
    {{ infra }} up -d --wait kafka

guild-topics:
    bash docker_compose/kafka/local.sh taskiq {{ infra }}

vector-topic:
    bash docker_compose/kafka/local.sh vector {{ infra }}

kafka-down:
    {{ infra }} stop kafka

registry:
    {{ infra }} up -d --wait schema_registry

registry-down:
    {{ infra }} stop schema_registry

vector: kafka vector-topic
    @{{ infra }} run --rm --no-deps -T vector --config /etc/vector/stdin.yaml --config /etc/vector/config.yaml

vector-up: kafka vector-topic
    {{ infra }} up -d --wait vector

vector-down:
    {{ infra }} --profile logging stop vector

monitoring:
    {{ infra }} --profile monitoring up -d --wait prometheus grafana

monitoring-down:
    {{ infra }} --profile monitoring stop grafana prometheus

up-all: kafka vector-topic
    {{ infra }} --profile logging --profile monitoring up -d --wait

guild-bindings cluster base:
    bash docker_compose/kafka/local.sh release {{quote(cluster)}} {{quote(base)}} {{ infra }}

secure := compose + " -p discord-kafka-secure -f docker_compose/kafka-secure.yaml --profile secure"
registry_secure := compose + " -p discord-kafka-secure -f docker_compose/schema_registry-secure.yaml --profile secure"

kafka-secure-init:
    bash docker_compose/kafka/secure/init.sh

kafka-secure:
    {{ secure }} up -d --wait --wait-timeout 90
    bash docker_compose/kafka/secure/provision.sh {{ secure }}

kafka-secure-down:
    {{ registry_secure }} down

integration-kafka-secure:
    bash tests/integration/kafka/secure.sh

guild-secure-bindings base:
    bash docker_compose/kafka/secure/release.sh {{quote(base)}} {{ registry_secure }}

kafka-secure-renew:
    bash docker_compose/kafka/secure/certificate.sh

registry-secure:
    {{ registry_secure }} up -d --wait --wait-timeout 90 kafka-secure
    bash docker_compose/schema_registry/provision.sh {{ registry_secure }}
    {{ registry_secure }} up -d --wait --wait-timeout 90 registry-envoy

registry-secure-down:
    {{ registry_secure }} stop registry-envoy registry-secure

integration-registry-secure:
    bash tests/integration/kafka/registry.sh

[positional-arguments]
kafka-validate *args:
    uv run --locked python -m src.kafka validate "$@"

[positional-arguments]
kafka-plan *args:
    uv run --locked python -m src.kafka plan "$@"

[positional-arguments]
kafka-apply *args:
    uv run --locked python -m src.kafka apply "$@"

[positional-arguments]
kafka-verify *args:
    uv run --locked python -m src.kafka verify "$@"

[positional-arguments]
kafka-bindings *args:
    uv run --locked python -m src.kafka bindings "$@"

kafka-secure-topology-init:
    bash docker_compose/kafka/secure/topology.sh {{ secure }}

[positional-arguments]
kafka-secure-topology +args:
    @bash docker_compose/kafka/secure/cli.sh "$@"

integration-topology-secure:
    bash tests/integration/kafka/topology_secure.sh

[positional-arguments]
kafka-import-plan *args:
    uv run --locked python -m src.kafka import-plan "$@"

[positional-arguments]
kafka-import +args:
    uv run --locked python -m src.kafka import "$@"

[positional-arguments]
kafka-config-plan +args:
    uv run --locked python -m src.kafka config-plan "$@"

[positional-arguments]
kafka-config-apply +args:
    uv run --locked python -m src.kafka config-apply "$@"

kafka-secure-config-init:
    bash docker_compose/kafka/secure/operator.sh configurer {{ secure }}

[positional-arguments]
kafka-lag +args:
    @uv run --locked python -m src.kafka lag "$@"

[positional-arguments]
kafka-group-init-plan +args:
    @uv run --locked python -m src.kafka group-init-plan "$@"

[positional-arguments]
kafka-group-init +args:
    @uv run --locked python -m src.kafka group-init "$@"

[positional-arguments]
kafka-recovery-plan +args:
    @uv run --locked python -m src.kafka recovery-plan "$@"

[positional-arguments]
kafka-recover +args:
    @uv run --locked python -m src.kafka recover "$@"

kafka-secure-recovery-init:
    bash docker_compose/kafka/secure/operator.sh recovery {{ secure }}
