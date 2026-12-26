local_env := if path_exists(".env") == "true" { " --env-file .env" } else { "" }
dev_env := if path_exists(".dev.env") == "true" { " --env-file .dev.env" } else { "" }
compose := "docker compose" + dev_env + local_env
infra := compose + " -f docker_compose/compose.yaml"

default:
    @just --list

test: unit contract integration
    uv run --locked pytest --cov=src

integration:
    bash tests/integration/kafka/topology.sh
    bash tests/integration/kafka/guild_topics.sh
    bash tests/integration/monitoring/stack.sh

[script('bash', '-eu')]
unit:
    uv run --locked pytest tests/unit
    bash tests/unit/monitoring/profiles.sh
    bash tests/unit/kafka/secure.sh
    bash tests/unit/kafka/registry.sh
    bash tests/unit/contracts/deployments.sh
    if command -v vector >/dev/null; then
        KAFKA_BOOTSTRAP_SERVERS=kafka:29092 KAFKA_LOG_TOPIC=analytics.logs.v1 \
            vector test docker_compose/vector/stdin.yaml docker_compose/vector/config.yaml tests/unit/vector/service_logs.yaml
    else
        {{ infra }} run --rm --no-deps -T -v "$PWD/tests/unit/vector:/tests:ro" vector \
            test /etc/vector/stdin.yaml /etc/vector/config.yaml /tests/service_logs.yaml
    fi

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
    {{ infra }} exec -T kafka bash < docker_compose/kafka/guild_topics.sh

kafka-down:
    {{ infra }} stop kafka

registry:
    {{ infra }} up -d --wait schema_registry

registry-down:
    {{ infra }} stop schema_registry

vector: kafka
    @{{ infra }} run --rm --no-deps -T vector --config /etc/vector/stdin.yaml --config /etc/vector/config.yaml

vector-up:
    {{ infra }} up -d --wait vector

vector-down:
    {{ infra }} --profile logging stop vector

monitoring:
    {{ infra }} --profile monitoring up -d --wait prometheus grafana

monitoring-down:
    {{ infra }} --profile monitoring stop grafana prometheus

up-all: && guild-topics
    {{ infra }} --profile logging --profile monitoring up -d --wait

guild-bindings cluster base:
    bash docker_compose/kafka/guild_release.sh {{quote(cluster)}} {{quote(base)}} {{ infra }} exec -T kafka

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

contract:
    uv run --locked pytest tests/contract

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
