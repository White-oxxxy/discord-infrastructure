set dotenv-load

compose := if path_exists(".dev.env") == "true" { "docker compose --env-file .dev.env" } else { "docker compose" }
infra := compose + " -f docker_compose/compose.yaml"

default:
    @just --list

up:
    {{ infra }} up -d --wait

down:
    {{ infra }} down

ps:
    {{ infra }} ps -a

logs $service="":
    {{ infra }} logs --tail=100 -f ${service:+"$service"}

kafka:
    {{ infra }} up -d --wait kafka

kafka-down:
    {{ infra }} stop kafka

registry:
    {{ infra }} up -d --wait schema_registry

registry-down:
    {{ infra }} stop schema_registry
