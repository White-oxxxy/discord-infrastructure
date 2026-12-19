# Общая инфраструктура Discord

Для локальной разработки нужны Docker Compose с поддержкой `include` и [just](https://github.com/casey/just). Команды выполняются из корня этого репозитория.

| Сервис | Запуск | Остановка | С хоста | В сети `discord-shared` |
| --- | --- | --- | --- | --- |
| Kafka | `just kafka` | `just kafka-down` | `127.0.0.1:9092` | `kafka:29092` |
| Schema Registry | `just registry` | `just registry-down` | [Список схем](http://127.0.0.1:8081/subjects) | `http://schema_registry:8081` |
| Vector | `just vector-up` | `just vector-down` | `127.0.0.1:24224` | `vector:24224` |

`just up` поднимает брокер и реестр. `just ps` показывает состояние, `just logs kafka` выводит логи. Перед `just down` остановите контейнеры других проектов, подключённые к общей сети.

[Compose](docker_compose/compose.yaml) создаёт сеть `discord-shared`. В проектах сервисов подключайте её как внешнюю только к тем контейнерам, которым нужен брокер. При изменении `DISCORD_NETWORK` задайте одинаковое значение во всех проектах.

## Настройки Compose

Для изменения портов, сети, версий образов или настроек Vector скопируйте [.env.example](.env.example) в `.env` в корне репозитория. Без файла действуют значения из таблицы. Команды just передают Compose существующие файлы `.dev.env` и `.env` в этом порядке. Окружение оболочки имеет приоритет. Для прямого запуска с `.env` используйте `docker compose --env-file .env -f docker_compose/compose.yaml up -d --wait`.

`KAFKA_PORT` меняет опубликованный порт и адрес, который брокер сообщает клиентам на хосте. В общей сети остаётся `kafka:29092`. При использовании существующего тома сохраните идентификатор кластера `KAFKA_CLUSTER_ID`.

## Логи

`just vector-up` запускает Kafka и Vector с источником Fluent. Для чтения JSON из stdin используйте `just vector`. [Фильтр](docker_compose/vector/config.yaml) принимает записи с `service` равным `analytics` или `guild` и типом `dev` или `analytic`. Если передан тег Fluent, он должен совпадать с `service`. Топик задаётся через `KAFKA_LOG_TOPIC` (по умолчанию `analytics.logs.v1`), порт Fluent через `VECTOR_PORT` (по умолчанию `24224`).

Команда `just test` выполняет [тесты фильтра](tests/unit/vector/service_logs.yaml) через установленный Vector или одноразовый контейнер. Для проверки доставки в Kafka выполните `just run-logs` в Guild или Analytics. В Guild есть также `just run-logs-docker` для отправки через Docker Fluentd. При изменении `VECTOR_PORT` укажите тот же порт в Guild.

## Существующий том Kafka

При первом запуске по умолчанию создаётся том `discord-infrastructure_kafka-data`. Для перехода со старого Compose проверьте имя тома через `docker volume ls`. Остановите прежний брокер и реестр перед запуском новых. Два брокера не должны использовать один том одновременно.

Если том называется `docker_compose_kafka-data`, создайте локальный `.dev.env` со следующими значениями.

```dotenv
KAFKA_DATA_VOLUME=docker_compose_kafka-data
KAFKA_DATA_EXTERNAL=true
```

Команды just подхватывают этот файл автоматически. При прямом запуске укажите `docker compose --env-file .dev.env -f docker_compose/compose.yaml up -d --wait`. Не удаляйте старый том при очистке прежнего проекта.
