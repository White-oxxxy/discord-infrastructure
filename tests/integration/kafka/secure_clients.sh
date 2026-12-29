set -euo pipefail
umask 077
cd /dev/shm
server=kafka-secure:29094
for name in guild-consumer guild-outbox guild-worker guild-scheduler guild-sender guild-history-worker; do
    {
        read -r user
        read -r password
    } < "/clients/$name.env"
    [[ $user == "KAFKA_SASL_USERNAME=$name" && $password =~ ^KAFKA_SASL_PASSWORD=[a-f0-9]{64}$ ]]
    cat > "$name.properties" <<EOF
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="$name" password="${password#*=}";
ssl.truststore.type=PEM
ssl.truststore.location=/clients/ca.pem
ssl.endpoint.identification.algorithm=https
request.timeout.ms=5000
EOF
    unset user password
done

publish() {
    kafka-console-producer --bootstrap-server "$server" --topic "$2" --sync \
        --producer.config "$1.properties" --producer-property "enable.idempotence=${4:-true}" \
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
history=guild.taskiq.member-history.v1
review_group=discord-guild-taskiq-review-v1
history_group=discord-guild-taskiq-member-history-v1

publish guild-outbox "$members" snapshot
publish guild-scheduler "$review" scheduled
publish guild-sender "$second" notified
publish guild-sender "$history" changed
[[ $(consume guild-worker "$review" "$review_group") == scheduled ]]
[[ $(consume guild-worker "$second" "$review_group") == notified ]]
[[ $(consume guild-history-worker "$history" "$history_group") == changed ]]
[[ $(consume guild-consumer "$directory" discord-guild-directory-v1) == observation ]]

expect_denied TopicAuthorizationException consume guild-worker "$history" "$review_group"
expect_denied TopicAuthorizationException consume guild-history-worker "$review" "$history_group"
expect_denied TopicAuthorizationException consume guild-history-worker "$second" "$history_group"
expect_denied GroupAuthorizationException consume guild-worker "$review" "$history_group"
expect_denied GroupAuthorizationException consume guild-history-worker "$history" "$review_group"
expect_denied TopicAuthorizationException publish guild-history-worker "$history" forbidden false
expect_denied TopicAuthorizationException publish guild-worker "$history" forbidden false
expect_denied TopicAuthorizationException publish guild-history-worker "$review" forbidden false
publish guild-scheduler "$history" periodic
expect_denied TopicAuthorizationException publish guild-outbox "$directory" forbidden
expect_denied TopicAuthorizationException publish guild-scheduler "$members" forbidden
expect_denied GroupAuthorizationException consume guild-consumer "$directory" discord-guild-taskiq-review-v1
expect_denied TopicAuthorizationException consume guild-worker "$members" discord-guild-taskiq-review-v1
grep -v '^ssl.truststore' guild-outbox.properties > untrusted.properties
sed 's/password="[^"]*"/password="invalid"/' guild-outbox.properties > invalid.properties
expect_denied SslAuthenticationException publish untrusted "$members" forbidden
expect_denied SaslAuthenticationException publish invalid "$members" forbidden
