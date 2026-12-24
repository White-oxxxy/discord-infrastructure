set -euo pipefail
umask 077
cd /dev/shm
server=kafka-secure:29094
for name in guild-consumer guild-outbox guild-worker guild-scheduler guild-sender; do
    source "/clients/$name.env"
    [[ $name == "$KAFKA_SASL_USERNAME" ]]
    cat > "$name.properties" <<EOF
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="$name" password="$KAFKA_SASL_PASSWORD";
ssl.truststore.type=PEM
ssl.truststore.location=/clients/ca.pem
ssl.endpoint.identification.algorithm=https
request.timeout.ms=5000
EOF
    unset KAFKA_SASL_USERNAME KAFKA_SASL_PASSWORD
done

publish() {
    kafka-console-producer --bootstrap-server "$server" --topic "$2" --sync \
        --producer.config "$1.properties" --producer-property enable.idempotence=true \
        --producer-property max.block.ms=10000 --producer-property delivery.timeout.ms=15000 <<< "$3"
}

consume() {
    kafka-console-consumer --bootstrap-server "$server" --topic "$2" \
        --consumer.config "$1.properties" --group "$3" --from-beginning \
        --max-messages 1 --timeout-ms 15000
}

expect_denied() {
    local expected=$1 output
    shift
    output=$("$@" 2>&1 || true)
    if ! grep -Fq "$expected" <<< "$output"; then
        echo "Expected $expected for $1 with $2" >&2
        exit 1
    fi
}

members=discord.guilddirectory.members.v1
directory=discord.collector.directory.v1
review=guild.taskiq.reassessment.v1
second=guild.taskiq.reevaluation.v1
publish guild-outbox "$members" snapshot
publish guild-scheduler "$review" scheduled
publish guild-sender "$second" notified
[[ $(consume guild-worker "$review" discord-guild-taskiq-review-v1) == scheduled ]]
[[ $(consume guild-worker "$second" discord-guild-taskiq-review-v1) == notified ]]
[[ $(consume guild-consumer "$directory" discord-guild-directory-v1) == observation ]]
expect_denied TopicAuthorizationException publish guild-outbox "$directory" forbidden
expect_denied TopicAuthorizationException publish guild-scheduler "$members" forbidden
expect_denied GroupAuthorizationException consume guild-consumer "$directory" discord-guild-taskiq-review-v1
expect_denied TopicAuthorizationException consume guild-worker "$members" discord-guild-taskiq-review-v1
grep -v '^ssl.truststore' guild-outbox.properties > untrusted.properties
sed 's/password="[^"]*"/password="invalid"/' guild-outbox.properties > invalid.properties
expect_denied SslAuthenticationException publish untrusted "$members" forbidden
expect_denied SaslAuthenticationException publish invalid "$members" forbidden
