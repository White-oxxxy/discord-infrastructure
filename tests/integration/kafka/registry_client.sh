set -euo pipefail
umask 077
cd /dev/shm
cat > registry.properties <<PROPERTIES
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="schema-registry" password="$(cat /registry/password)";
ssl.truststore.type=PEM
ssl.truststore.location=/registry/ca.pem
ssl.endpoint.identification.algorithm=https
request.timeout.ms=5000
PROPERTIES

expect_denied() {
    local expected=$1 output
    shift
    output=$("$@" 2>&1 || true)
    grep -Fq "$expected" <<< "$output" || { echo "Expected $expected" >&2; exit 1; }
}

topic=discord.guilddirectory.members.v1
server=kafka-secure:29094
expect_denied TopicAuthorizationException kafka-console-producer --bootstrap-server "$server" \
    --producer.config registry.properties --topic "$topic" --sync <<< forbidden
expect_denied TopicAuthorizationException kafka-console-consumer --bootstrap-server "$server" \
    --consumer.config registry.properties --topic "$topic" --partition 0 --timeout-ms 10000
grep -v '^ssl.truststore' registry.properties > untrusted.properties
expect_denied SslAuthenticationException kafka-console-producer --bootstrap-server "$server" \
    --producer.config untrusted.properties --topic _schemas --sync --producer-property max.block.ms=10000 <<< forbidden
