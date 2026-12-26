set -euo pipefail
umask 077
environment=${1:?Expected deployment environment}
report=${2:?Expected verified report}
expected=${3:?Expected admission digest}
repo=${GITHUB_REPOSITORY:?Expected Infrastructure repository}
directory=${ROLLOUT_HOME:?Expected rollout directory}
[[ $directory == /* && -x $directory/rollout && -x $directory/verify ]]
[[ $expected =~ ^[a-f0-9]{64}$ && $GITHUB_SHA =~ ^[a-f0-9]{40}$ ]]
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
cp "$report" "$work/report"

check_admission() {
    bash scripts/contracts/last-deployment.sh "$environment" --snapshot "$@" > "$work/current" || return 1
    local actual
    actual=$(bash scripts/contracts/admission.sh "$work/current" "$work/report") || return 1
    [[ $actual == "$expected" ]] || { echo "Stale deployment or changed report" >&2; return 1; }
}

set_status() {
    jq -n --arg state "$1" '{state: $state, auto_inactive: false}' |
        gh api --method POST "repos/$repo/deployments/$id/statuses" --input - |
        jq -er --arg state "$1" 'select(.state == $state) | .id | numbers'
}

check_admission
jq -e --arg env "$environment" --arg sha "$GITHUB_SHA" --arg version "${RELEASE_TAG#v}" '
    select(.environment == $env and .release.version == $version and (.subjects | length > 0)) |
    {ref: $sha, environment: $env, task: "deploy-contracts", auto_merge: false, payload: .}
' "$work/report" > "$work/request"
id=$(gh api --method POST "repos/$repo/deployments" --input "$work/request" |
    jq -er --slurpfile request "$work/request" '
        select(.environment == $request[0].environment and .task == $request[0].task and .sha == $request[0].ref) |
        select((.payload | if type == "string" then fromjson else . end) == $request[0].payload) |
        .id | numbers
    ')
[[ $id =~ ^[0-9]+$ ]]
status=$(set_status in_progress)

check_admission "$id" "$status"

if ! (
    unset GH_TOKEN
    "$directory/rollout" "$environment" "$work/report" &&
        "$directory/verify" "$environment" "$work/report"
); then
    check_admission "$id" "$status"
    set_status failure > /dev/null
    exit 1
fi

check_admission "$id" "$status"
set_status success > /dev/null
