local_env := if path_exists(".env") == "true" { " --env-file .env" } else { "" }
dev_env := if path_exists(".dev.env") == "true" { " --env-file .dev.env" } else { "" }
compose := "docker compose" + dev_env + local_env
infra := compose + " -f docker_compose/compose.yaml"

default:
    @just --list

test: unit integration

integration:
    bash tests/integration/kafka/guild_topics.sh
    bash tests/integration/monitoring/stack.sh

[script('bash', '-eu')]
unit:
    bash tests/unit/monitoring/profiles.sh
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
