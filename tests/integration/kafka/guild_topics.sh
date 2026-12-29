set -euo pipefail

work=$(mktemp -d)
port=$(uv run --locked python -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1])')
broker=$(docker run --rm -d -p "127.0.0.1:$port:9092" \
    -e CLUSTER_ID=MkU3OEVBNTcwNTJENDM2Qk \
    -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
    -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:29093 \
    -e KAFKA_LISTENERS=INTERNAL://:29092,CONTROLLER://:29093,CLIENT://:29094,EXTERNAL://:9092 \
    -e "KAFKA_ADVERTISED_LISTENERS=INTERNAL://localhost:29092,CLIENT://localhost:29094,EXTERNAL://127.0.0.1:$port" \
    -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=INTERNAL:PLAINTEXT,CONTROLLER:PLAINTEXT,CLIENT:SASL_PLAINTEXT,EXTERNAL:PLAINTEXT \
    -e KAFKA_SASL_ENABLED_MECHANISMS=PLAIN \
    -e 'KAFKA_LISTENER_NAME_CLIENT_PLAIN_SASL_JAAS_CONFIG=org.apache.kafka.common.security.plain.PlainLoginModule required user_scheduler="test-scheduler" user_worker="test-worker";' \
    -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
    -e KAFKA_INTER_BROKER_LISTENER_NAME=INTERNAL \
    -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
    -e KAFKA_AUTHORIZER_CLASS_NAME=org.apache.kafka.metadata.authorizer.StandardAuthorizer \
    -e KAFKA_SUPER_USERS=User:ANONYMOUS \
    "confluentinc/cp-kafka:${CONFLUENT_VERSION:-7.8.0}")
trap 'docker rm -fv "$broker" >/dev/null; rm -rf "$work"' EXIT

for attempt in {1..60}; do
    if docker logs "$broker" 2>&1 | grep 'Kafka Server started' >/dev/null; then
        break
    fi
    if [[ $attempt == 60 ]]; then
        docker logs --tail 30 "$broker"
        exit 1
    fi
    sleep 1
done

client=(docker exec -i -e KAFKA_BOOTSTRAP_SERVERS=localhost:29092 "$broker")
cli=(uv run --locked python -m src.kafka --manifest "$work/manifest" --cluster MkU3OEVBNTcwNTJENDM2Qk --local-port "$port")
"${cli[@]}" bootstrap --scope vector
"${cli[@]}" verify --scope vector
topic=guild.taskiq.reassessment.v1
"${cli[@]}" bootstrap --scope taskiq
echo signal | "${client[@]}" kafka-console-producer --bootstrap-server localhost:29092 --topic "$topic"
"${cli[@]}" bootstrap --scope taskiq
"${client[@]}" kafka-get-offsets --bootstrap-server localhost:29092 --topic "$topic" | grep -Fx "$topic:0:1"

"${client[@]}" env GUILD_TASKIQ_SCHEDULER_PRINCIPAL=User:scheduler GUILD_TASKIQ_SENDER_PRINCIPAL=User:sender \
    GUILD_TASKIQ_WORKER_PRINCIPAL=User:worker GUILD_TASKIQ_HISTORY_PRINCIPAL=User:history bash -s -- \
    review guild.taskiq.reassessment.v1 discord-guild-taskiq-review-v1 \
    review guild.taskiq.reevaluation.v1 discord-guild-taskiq-review-v1 \
    history guild.taskiq.member-history.v1 discord-guild-taskiq-member-history-v1 < docker_compose/kafka/guild_acls.sh
rules=$("${client[@]}" kafka-acls --bootstrap-server localhost:29092 --list)
echo "$rules"
grep -Fq 'discord-guild-taskiq-review-v1' <<< "$rules"
grep -Fq 'discord-guild-taskiq-member-history-v1' <<< "$rules"
grep -Fq 'User:history, host=*, operation=READ' <<< "$rules"
grep -Fq 'User:worker, host=*, operation=READ' <<< "$rules"
grep -Fq 'User:scheduler, host=*, operation=WRITE' <<< "$rules"
if grep -Eq 'operation=(CREATE|DELETE|ALTER|ALL|IDEMPOTENT_WRITE)' <<< "$rules"; then
    exit 1
fi

"${client[@]}" bash -eu <<'EOF'
for role in worker scheduler; do
    printf '%s\n' security.protocol=SASL_PLAINTEXT sasl.mechanism=PLAIN \
        "sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username=\"$role\" password=\"test-$role\";" > "/tmp/$role.properties"
done

topic=guild.taskiq.reevaluation.v1
producer=(kafka-console-producer --bootstrap-server localhost:29094 --topic "$topic" --sync)
"${producer[@]}" --producer.config /tmp/scheduler.properties --producer-property enable.idempotence=true <<< signal
received=$(kafka-console-consumer --bootstrap-server localhost:29094 --topic "$topic" \
    --consumer.config /tmp/worker.properties --group discord-guild-taskiq-review-v1 \
    --from-beginning --max-messages 1 --timeout-ms 15000)
[[ "$received" == signal ]]

denied=$("${producer[@]}" --producer.config /tmp/worker.properties \
    --producer-property enable.idempotence=false <<< forbidden 2>&1 || true)
if ! grep -q 'TopicAuthorizationException' <<< "$denied"; then
    echo "$denied" >&2
    exit 1
fi
EOF

"${client[@]}" kafka-configs --bootstrap-server localhost:29092 --entity-type topics \
    --entity-name "$topic" --alter --add-config retention.ms=7200000
if output=$("${cli[@]}" bootstrap --scope taskiq 2>&1); then
    exit 1
fi
echo "$output"
grep -Fq "Topology mismatch" <<< "$output"
bash tests/integration/kafka/guild_bindings.sh "$broker" "$port"
