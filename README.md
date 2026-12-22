# Общая инфраструктура Discord

Для локальной разработки нужны Docker Compose с поддержкой `include` и [just](https://github.com/casey/just). Команды выполняются из корня этого репозитория.

| Сервис | Запуск | Остановка | С хоста | В сети `discord-shared` |
| --- | --- | --- | --- | --- |
| Kafka | `just kafka` | `just kafka-down` | `127.0.0.1:9092` | `kafka:29092` |
| Schema Registry | `just registry` | `just registry-down` | [Список схем](http://127.0.0.1:8081/subjects) | `http://schema_registry:8081` |
| Vector | `just vector-up` | `just vector-down` | `127.0.0.1:24224` | `vector:24224` |
| Prometheus | `just monitoring` | `just monitoring-down` | [Prometheus](http://127.0.0.1:9090) | Отдельная сеть monitoring |
| Grafana | `just monitoring` | `just monitoring-down` | [Grafana](http://127.0.0.1:3000) | Отдельная сеть monitoring |

`just up` поднимает брокер и реестр. `just ps` показывает состояние, `just logs kafka` выводит логи. Перед `just down` остановите контейнеры других проектов, подключённые к общей сети.

[Compose](docker_compose/compose.yaml) создаёт сеть `discord-shared`. В проектах сервисов подключайте её как внешнюю только к тем контейнерам, которым нужен брокер. При изменении `DISCORD_NETWORK` задайте одинаковое значение во всех проектах.

## Настройки Compose

Для изменения портов, сети, версий образов или настроек Vector скопируйте [.env.example](.env.example) в `.env` в корне репозитория. Без файла действуют значения из таблицы. Команды just передают Compose существующие файлы `.dev.env` и `.env` в этом порядке. Окружение оболочки имеет приоритет. Для прямого запуска с `.env` используйте `docker compose --env-file .env -f docker_compose/compose.yaml up -d --wait`.

`KAFKA_PORT` меняет опубликованный порт и адрес, который брокер сообщает клиентам на хосте. В общей сети остаётся `kafka:29092`. При использовании существующего тома сохраните идентификатор кластера `KAFKA_CLUSTER_ID`.

## Мониторинг

Профиль `monitoring` запускается отдельно от Kafka, Schema Registry и Vector. Перед первым запуском задайте в локальном `.env` непустой `GRAFANA_ADMIN_PASSWORD`. Для генерации пароля можно использовать `openssl rand -hex 24`. Пароль передаётся только Grafana. Для существующего тома смените пароль через интерфейс Grafana.

- `just monitoring` запускает Prometheus и Grafana. Для запуска всего проекта с Vector используйте `just up-all`.
- `just monitoring-down` останавливает только мониторинг. Данные хранятся в отдельных томах. `just down` останавливает все профили и сохраняет тома.
- `just logs prometheus` и `just logs grafana` показывают логи сервисов.

Войдите в [Grafana](http://127.0.0.1:3000) под пользователем `admin`. В Explore уже выбран [источник Prometheus](docker_compose/grafana/datasources/prometheus-datasource.yaml) с UID `discord-prometheus`. Запрос `up{job="prometheus"}` проверяет сбор собственных метрик Prometheus. Интервал опроса составляет 15 секунд, тайм-аут 5 секунд, срок хранения по умолчанию 7 дней. Порты опубликованы на loopback. У Prometheus нет встроенной в этот проект авторизации.

### Экспортёры очередей Guild

### Мониторинг Inbox

[Guild Inbox](http://127.0.0.1:3000/d/discord-guild-inbox/guild-inbox) показывает доступность процессов commands, число ключей в памяти, успешные захваты и промахи, частоту и p95 расширенного поиска, истечения TTL и конфликты сериализации. Фильтры позволяют выбрать реплику и подписку. Включите [метрики Inbox](../discord-guild/README.md#метрики-inbox) в Guild. По умолчанию [цель](docker_compose/prometheus/targets/commands-guild.yml) использует `host.docker.internal:9110`. Для своих адресов задайте файлы `commands-guild*.yml` в каталоге целей. Если HTTP-сервер выключен, настроенная цель останется недоступной. Для работающего стека после добавления job перезапустите профиль мониторинга.

### Мониторинг очередей

На [Guild Queues](http://127.0.0.1:3000/d/discord-guild-queues/guild-queues) показаны доступность экспортёра, давность снимка и состояние очередей. Запустите [отдельный процесс Guild](../discord-guild/README.md#метрики-очередей) командой `just metrics-exporter` из репозитория Guild. Для Docker Desktop [цель экспортёра](docker_compose/prometheus/targets/exporter-guild.yml) по умолчанию доступна по адресу `host.docker.internal:9109`. В собственном каталоге целей используйте имя `exporter-guild*.yml`. В пределах одного job перечисляйте только реплики одной БД Guild из одного окружения. После обновления конфигурации работающего Prometheus перезапустите профиль через `just monitoring-down` и `just monitoring`.

Для двух активных экспортёров на Docker Desktop укажите в `exporter-guild.yml`

```yaml
- targets: ["host.docker.internal:9109", "host.docker.internal:9110"]
```

[Правила Prometheus](docker_compose/prometheus/rules/guild-queues.yml) каждые 15 секунд выбирают один самый свежий снимок доступной цели. Показатели очередей на Guild Queues исчезают, если всем снимкам уже 90 секунд или больше. Доступность и давность снимка видны отдельно по каждому адресу. При изменении интервала чтения БД проверьте порог 90 секунд и синхронизацию часов Prometheus и CockroachDB.

### Воркеры Guild

После запуска откройте [Guild Worker](http://127.0.0.1:3000/d/discord-guild-worker/guild-worker) в папке Guild. Для оценки состояния очереди оставьте выбранными все реплики. При выборе отдельной реплики видны только её опросы. У свободной реплики без партиции может отсутствовать время последнего опроса. Фильтр очереди действует только на показатели обработки и сигналов, включая давность опроса.

Изменяйте [дашборд](docker_compose/grafana/dashboards/Guild/worker.json) в Git. [Провайдер](docker_compose/grafana/providers/discord.yaml) перечитывает файлы каждые 30 секунд. Для нового сервиса добавьте подкаталог с его именем в `docker_compose/grafana/dashboards/` и JSON с уникальным UID.

Включите [экспорт в Guild](../discord-guild/README.md#метрики-воркера). Для Docker Desktop [список целей](docker_compose/prometheus/targets/guild.yml) по умолчанию содержит `host.docker.internal:9108`. Пока воркер выключен, его статус DOWN ожидаем. Проверьте [цели](http://127.0.0.1:9090/targets) и запрос `up{job="discord-guild-worker"}` в Grafana.

Для нескольких процессов задайте каждой реплике отдельный адрес. Можно указать `PROMETHEUS_TARGETS_DIR` в `.env` как абсолютный путь к локальному каталогу. После смены каталога повторите `just monitoring`. Prometheus перечитывает файлы `guild*.yml` внутри него автоматически. Пример для двух локальных процессов

```yaml
- targets: ["host.docker.internal:9108", "host.docker.internal:9111"]
```

В Linux без Docker Desktop или при контейнерном запуске укажите адреса, доступные из сети Prometheus. Для контейнеров используйте отдельную сеть `discord-infrastructure_monitoring` и DNS-имена реплик. Открывать порт метрик в публичную сеть не требуется.

## Сигналы Taskiq для Guild

`just kafka` и `just up` после готовности брокера выполняют `just guild-topics`. Для уже запущенной Kafka достаточно `just guild-topics`. При прямом запуске через Docker Compose выполните эту команду отдельно.

[Сценарий подготовки](docker_compose/kafka/guild_topics.sh) создаёт отсутствующие топики `guild.taskiq.reassessment.v1` и `guild.taskiq.reevaluation.v1`. Каждый получает одну партицию и локально одну реплику. Два вида сигналов могут обрабатываться независимо. В группе `discord-guild-taskiq-review-v1` одновременно получить назначение могут максимум два потребителя.

Для повторяемых сигналов заданы `cleanup.policy=delete`, `retention.ms=3600000` и `segment.ms=600000`. Час хранения не гарантирует удаление сообщения ровно через час. Kafka очищает сегменты периодически. Задания сохраняются в CockroachDB. При несовпадении настроек проверка завершается ошибкой и оставляет существующие данные и конфигурацию без изменений.

### Защищённый кластер

Локальный Compose использует PLAINTEXT без разграничения прав. Для кластера с аутентификацией и включённым авторизатором запускайте сценарии отдельно с административной учётной записью из окружения с CLI Confluent Kafka. Укажите адрес, путь к защищённому файлу свойств клиента, число реплик и имена существующих пользователей. Пример для трёх брокеров

```sh
export KAFKA_BOOTSTRAP_SERVERS=kafka.example.org:9093
export KAFKA_COMMAND_CONFIG=/run/secrets/admin.properties
export GUILD_TASKIQ_REPLICAS=3
export GUILD_TASKIQ_SCHEDULER_PRINCIPAL=User:guild-scheduler
export GUILD_TASKIQ_WORKER_PRINCIPAL=User:guild-worker
bash docker_compose/kafka/guild_topics.sh
bash docker_compose/kafka/guild_acls.sh
```

[Сценарий ACL](docker_compose/kafka/guild_acls.sh) добавляет Scheduler права Describe и Write на оба топика. Worker получает Describe и Read на оба топика и Read на группу `discord-guild-taskiq-review-v1`. Worker запускает только Consumer. Сценарий не выдаёт ему Write и IdempotentWrite. Ранее выданные права автоматически не отзываются.

Сценарий не отзывает существующие разрешения. Проверьте унаследованные права, включая шаблоны, и запретите создание топиков рабочими клиентами. Публикация новых сигналов из Worker в эту модель пока не входит.

`just unit` проверяет Vector и состав четырёх комбинаций профилей Compose. `just integration` поднимает изолированную временную Kafka без внешней сети, проверяет повторную подготовку, права и обнаружение расхождений. Затем запускает временные Prometheus и Grafana, проверяет конфигурацию через promtool и запрашивает тестовую цель через API Grafana. Также проверяет загрузку Guild Worker, Guild Queues и Guild Inbox и выполняет запросы всех панелей с тестовыми значениями переменных. Для проверки нужны curl и jq. `just test` выполняет обе группы.

## Логи

`just vector-up` запускает Kafka и Vector с источником Fluent. Для чтения JSON из stdin используйте `just vector`. [Фильтр](docker_compose/vector/config.yaml) принимает записи с `service` равным `analytics` или `guild` и типом `dev` или `analytic`. Если передан тег Fluent, он должен совпадать с `service`. Топик задаётся через `KAFKA_LOG_TOPIC` (по умолчанию `analytics.logs.v1`), порт Fluent через `VECTOR_PORT` (по умолчанию `24224`).

Команда `just unit` выполняет [тесты фильтра](tests/unit/vector/service_logs.yaml) через установленный Vector или одноразовый контейнер. Для проверки доставки в Kafka выполните `just run-logs` в Guild или Analytics. В Guild есть также `just run-logs-docker` для отправки через Docker Fluentd. При изменении `VECTOR_PORT` укажите тот же порт в Guild.

## Существующий том Kafka

При первом запуске по умолчанию создаётся том `discord-infrastructure_kafka-data`. Для перехода со старого Compose проверьте имя тома через `docker volume ls`. Остановите прежний брокер и реестр перед запуском новых. Два брокера не должны использовать один том одновременно.

Если том называется `docker_compose_kafka-data`, создайте локальный `.dev.env` со следующими значениями.

```dotenv
KAFKA_DATA_VOLUME=docker_compose_kafka-data
KAFKA_DATA_EXTERNAL=true
```

Команды just подхватывают этот файл автоматически. При прямом запуске укажите `docker compose --env-file .dev.env -f docker_compose/compose.yaml up -d --wait`. Не удаляйте старый том при очистке прежнего проекта.
