guild_clients=(
    guild-consumer
    guild-outbox
    guild-scheduler
    guild-worker
    guild-sender
    guild-history-worker
)

create_client() {
    local directory=$1 role=$2 password
    password=$(openssl rand -hex 32)
    [[ $password =~ ^[a-f0-9]{64}$ ]]

    printf 'KAFKA_SASL_USERNAME=%s\nKAFKA_SASL_PASSWORD=%s\n' "$role" "$password" > "$directory/$role.env"
}

create_clients() {
    local name

    for name in "${guild_clients[@]}"; do
        create_client "$1" "$name"
    done
}
