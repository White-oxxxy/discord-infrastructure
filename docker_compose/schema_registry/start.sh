set -euo pipefail
umask 077
password=$(cat /run/registry/password)
[[ $password =~ ^[0-9a-f]{64}$ ]]
cat > /dev/shm/registry.properties <<PROPERTIES
host.name=127.0.0.1
listeners=http://127.0.0.1:8081
schema.registry.group.id=schema-registry
schema.compatibility.level=BACKWARD_TRANSITIVE
kafkastore.bootstrap.servers=SASL_SSL://kafka-secure:29094
kafkastore.topic=_schemas
kafkastore.topic.replication.factor=1
kafkastore.security.protocol=SASL_SSL
kafkastore.sasl.mechanism=SCRAM-SHA-512
kafkastore.sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="schema-registry" password="$password";
kafkastore.ssl.truststore.type=PEM
kafkastore.ssl.truststore.location=/run/registry/ca.pem
kafkastore.ssl.endpoint.identification.algorithm=https
PROPERTIES
exec schema-registry-start /dev/shm/registry.properties
