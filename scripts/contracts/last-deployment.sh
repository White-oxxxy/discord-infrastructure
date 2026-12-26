set -euo pipefail
environment=${1:?Expected deployment environment}
mode=${2:---release}
[[ $mode == --release || $mode == --snapshot ]]
active=${3:-0}
status=${4:-0}
[[ $active =~ ^[0-9]+$ && $status =~ ^[0-9]+$ ]]
repo=${GITHUB_REPOSITORY:?Expected Infrastructure repository}
[[ $environment =~ ^[a-zA-Z0-9._-]+$ ]]
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

gh api --paginate --slurp "repos/$repo/deployments?environment=$environment&task=deploy-contracts&per_page=100" > "$work/pages"
jq -ec --arg env "$environment" '
    add | map(select(.environment == $env and .task == "deploy-contracts"))
' "$work/pages" > "$work/deployments"

jq -r '.[].id' "$work/deployments" > "$work/ids"
while read -r id; do
    [[ $id =~ ^[0-9]+$ ]]
    gh api --paginate --slurp "repos/$repo/deployments/$id/statuses?per_page=100" |
        jq -ec --argjson id "$id" '
            add | max_by(.created_at, .id) |
            select((.id | type) == "number" and (.created_at | strings | length) > 0) |
            {deployment: $id, state, created_at, id}
        '
done < "$work/ids" > "$work/statuses"

jq -sc --arg mode "$mode" --argjson active "$active" --argjson status "$status" --slurpfile deployments "$work/deployments" '
    if $active == 0 then .
    elif any(.[]; .deployment == $active and .id == $status and .state == "in_progress")
    then map(select(.deployment != $active))
    else error("Deployment ownership changed") end |
    sort_by(.deployment) as $statuses |
    if any(.[]; .state != "success" and .state != "failure" and .state != "error" and .state != "inactive")
    then error("Unresolved deployment in this environment")
    else . end |
    map(select(.state == "success")) | max_by(.created_at, .id) as $last |
    if $last == null then
        if any(.[]; .state == "inactive") then error("No active release") else null end
    else
        $deployments[0][] | select(.id == $last.deployment) |
        .payload | if type == "string" then fromjson else . end |
        .release | if type == "object" then . else error("Missing release manifest") end
    end |
    if $mode == "--snapshot" then {release: ., statuses: $statuses} else . end
' "$work/statuses"
