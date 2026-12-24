set -euo pipefail
environment=${1:?Expected deployment environment}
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
        jq -ec --argjson id "$id" 'add | max_by(.created_at, .id) | {deployment: $id, state, created_at, id}'
done < "$work/ids" > "$work/statuses"

jq -sc --slurpfile deployments "$work/deployments" '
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
    end
' "$work/statuses"
