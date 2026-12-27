check_group_initialization() {
    local work=$1
    local group=discord-guild-directory-v1
    local digest
    shift

    "$@" group-init-plan --group "$group" > "$work/group-plan"
    jq -e '
        .target == 0 and .blocked == [] and
        (.current | map(.topic) | sort) == ["discord.collector.coverage.v1", "discord.collector.directory.v1"] and
        all(.current[].partitions[]; .committed == null and .earliest == 0)
    ' "$work/group-plan" >/dev/null

    digest=$(jq -er .digest "$work/group-plan")
    local args=(group-init --group "$group" --new-group --consumers-stopped --approve "$digest")
    "$@" "${args[@]}" > "$work/group-result"
    jq -e 'length == 2 and all(.[].partitions[]; .committed == 0)' "$work/group-result" >/dev/null

    if "$@" "${args[@]}" 2>"$work/group-error"; then exit 1; fi
    grep -q 'Blocked or stale' "$work/group-error"

    if "$@" group-init-plan --group "$group" > "$work/group-blocked"; then exit 1; fi
    jq -e '.blocked | length >= 2' "$work/group-blocked" >/dev/null
}
