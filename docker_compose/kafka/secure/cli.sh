set -euo pipefail
root=${KAFKA_SECURE_DIR:-.kafka-secure}
directory="$root/topology"
manifest="$root/manifest"
if [[ -f $directory/manifest ]]; then
    [[ ! -e $manifest ]] || { echo "Competing Kafka manifests" >&2; exit 1; }
    manifest="$directory/manifest"
fi
role=reader
case "${1:?Expected Kafka CLI command}" in
    apply|bootstrap) role=creator ;;
    config-apply) role=configurer ;;
    group-init|recover) role=recovery ;;
    lag|group-init-plan|recovery-plan|plan|config-plan|import-plan|import|verify|bindings|validate|release|grants|recovery-grants) ;;
    *) exit 1 ;;
esac
{
    read -r username
    read -r password
} < "$directory/$role.env"
[[ $username == "KAFKA_SASL_USERNAME=topology-$role" && $password =~ ^KAFKA_SASL_PASSWORD=[a-f0-9]{64}$ ]]
export KAFKA_ADMIN_USERNAME=${username#*=}
export KAFKA_ADMIN_PASSWORD=${password#*=}
exec uv run --locked python -m src.kafka "$@" --config "$directory/admin.toml" --manifest "$manifest"
