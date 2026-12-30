prepare_secure_mount() {
    local service=$1 directory="$KAFKA_SECURE_DIR/$2"
    shift 2

    local image user uid file
    local -a paths=() probe=(docker run --rm --network none --entrypoint bash)

    read -r image user < <(
        "${compose[@]}" config --format json |
            jq -er --arg service "$service" '
                .services[$service] | [(.image // error("Unknown service")), (.user // "")] | @tsv
            '
    )
    if [[ -n $user ]]; then
        probe+=(--user "$user")
    fi

    for file in "$@"; do
        [[ -f $directory/$file && ! -L $directory/$file ]]
        paths+=("$directory/$file")
    done

    uid=$("${probe[@]}" --mount "type=bind,src=$directory,dst=/run/check,readonly" "$image" -ec '
        for file in "$@"; do
            if [[ ! -r /run/check/$file ]]; then
                id -u
                break
            fi
        done
    ' bash "$@")

    [[ -n $uid ]] || return 0
    [[ $uid =~ ^[1-9][0-9]*$ ]]

    echo "Granting read access to temporary $service files for UID $uid"
    setfacl -m "u:$uid:--x" "$directory"
    setfacl -m "u:$uid:r--" "${paths[@]}"
}

prepare_broker_mount() {
    prepare_secure_mount kafka-secure broker ca.pem cluster.id server.p12 store.pass
}

prepare_registry_mounts() {
    prepare_secure_mount registry-secure registry ca.pem password
    prepare_secure_mount registry-envoy registry-tls/envoy ca.pem cert.pem key.pem
}
