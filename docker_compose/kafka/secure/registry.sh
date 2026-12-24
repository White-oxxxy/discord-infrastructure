set -euo pipefail
[[ $1 == "$(cat /run/kafka/cluster.id)" ]]
client=(--bootstrap-server "$KAFKA_BOOTSTRAP_SERVERS" --command-config "$KAFKA_COMMAND_CONFIG")
case "$2" in
    provision)
        kafka-topics "${client[@]}" --create --if-not-exists --topic _schemas \
            --partitions 1 --replication-factor 1 --config cleanup.policy=compact >&2
        ;;
    verify) ;;
    grant)
        grant=(kafka-acls "${client[@]}" --add --allow-principal User:schema-registry)
        "${grant[@]}" --topic _schemas --operation Read --operation Write --operation DescribeConfigs
        "${grant[@]}" --group schema-registry --operation Read
        exit 0
        ;;
    *) exit 1 ;;
esac
description=$(kafka-topics "${client[@]}" --describe --topic _schemas)
id=$(awk '$1=="Topic:" && $2=="_schemas" && $3=="TopicId:" && $5=="PartitionCount:" && $6==1 && $7=="ReplicationFactor:" && $8==1 && /cleanup.policy=compact(,|$)/ && !/cleanup.policy=compact,delete/ {print $4}' <<< "$description")
[[ $id =~ ^[a-zA-Z0-9_-]{21}[AQgw]$ && $id != AAAAAAAAAAAAAAAAAAAAAA ]] || {
    echo "Missing or incompatible _schemas topic" >&2
    exit 1
}
printf '%s\n_schemas %s\n' "$1" "$id"
