set -euo pipefail
umask 077
cd /dev/shm
id=$(cat /run/kafka/cluster.id)
password=$(cat /run/kafka/store.pass)
[[ $id =~ ^[a-zA-Z0-9_-]{22}$ && $password =~ ^[0-9a-f]{64}$ ]]
[[ $KAFKA_SECURE_PORT =~ ^[0-9]{1,5}$ ]]
cat > admin.properties <<EOF
security.protocol=SSL
ssl.truststore.type=PEM
ssl.truststore.location=/run/kafka/ca.pem
ssl.keystore.type=PKCS12
ssl.keystore.location=/run/kafka/server.p12
ssl.keystore.password=$password
ssl.key.password=$password
ssl.endpoint.identification.algorithm=https
EOF

cat > broker.properties <<EOF
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@localhost:29093
controller.listener.names=CONTROLLER
inter.broker.listener.name=INTERNAL
listeners=INTERNAL://127.0.0.1:29092,CONTROLLER://127.0.0.1:29093,CLIENT://:29094,EXTERNAL://:9092
advertised.listeners=INTERNAL://localhost:29092,CLIENT://kafka-secure:29094,EXTERNAL://127.0.0.1:$KAFKA_SECURE_PORT
listener.security.protocol.map=INTERNAL:SSL,CONTROLLER:SSL,CLIENT:SASL_SSL,EXTERNAL:SASL_SSL
listener.name.internal.ssl.client.auth=required
listener.name.controller.ssl.client.auth=required
sasl.enabled.mechanisms=SCRAM-SHA-512
listener.name.client.scram-sha-512.sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required;
listener.name.external.scram-sha-512.sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required;
authorizer.class.name=org.apache.kafka.metadata.authorizer.StandardAuthorizer
super.users=User:CN=kafka-secure
allow.everyone.if.no.acl.found=false
auto.create.topics.enable=false
group.initial.rebalance.delay.ms=0
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
log.dirs=/var/lib/kafka/data
EOF
grep '^ssl\.' admin.properties >> broker.properties
meta=/var/lib/kafka/data/meta.properties
if [[ -f $meta ]]; then
    grep -Fxq "cluster.id=$id" "$meta" || { echo "Kafka storage identity mismatch" >&2; exit 1; }
else
    kafka-storage format --cluster-id="$id" --config broker.properties
fi
exec kafka-server-start /dev/shm/broker.properties
