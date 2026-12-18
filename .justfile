local_env := if path_exists(".env") == "true" { " --env-file .env" } else { "" }
dev_env := if path_exists(".dev.env") == "true" { " --env-file .dev.env" } else { "" }
compose := "docker compose" + dev_env + local_env
infra := compose + " -f docker_compose/compose.yaml"

default:
    @just --list

up:
    {{ infra }} up -d --wait

down:
    {{ infra }} --profile logging down

ps:
    {{ infra }} --profile logging ps -a

logs $service="":
    {{ infra }} --profile logging logs --tail=100 -f ${service:+"$service"}

kafka:
    {{ infra }} up -d --wait kafka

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
