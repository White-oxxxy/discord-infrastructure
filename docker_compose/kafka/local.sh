set -euo pipefail
command=$1
shift
case "$command" in
    release)
        cluster=$1
        args=(release --base "$2")
        shift 2 ;;
    taskiq|vector)
        args=(bootstrap --scope "$command")
        cluster=$("$@" exec -T kafka printenv CLUSTER_ID)
        if [[ $command == vector ]]; then
            topic=$("$@" --profile logging config --format json | jq -er .services.vector.environment.KAFKA_LOG_TOPIC)
            args+=(--log-topic "$topic")
        fi ;;
    *) exit 1 ;;
esac
address=$("$@" port kafka 9092)
[[ $address =~ ^127[.]0[.]0[.]1:[0-9]{1,5}$ ]]
exec uv run --locked python -m src.kafka "${args[@]}" --local-port "${address##*:}" --cluster "$cluster"
