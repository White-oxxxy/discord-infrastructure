set -euo pipefail
umask 077
tag=${1:?Expected release tag}
environment=${2:?Expected environment}
destination=${3:?Expected report path}
repo=White-oxxxy/discord-contracts
[[ $tag =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ && ! -e $destination ]]
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

gh api "repos/$repo/releases/tags/$tag" > "$work/release"
digest=$(jq -er --arg tag "$tag" '
    select(.tag_name == $tag and .immutable == true and (.draft | not) and (.prerelease | not)) |
    .assets[] | select(.name == "events.release.json") | .digest
' "$work/release")
[[ $digest =~ ^sha256:[a-f0-9]{64}$ ]]
gh release download "$tag" --repo "$repo" -p events.release.json -p events.pb -p events.lock -D "$work"
revision=$(gh api "repos/$repo/commits/$tag" --jq .sha)
[[ $revision =~ ^[a-f0-9]{40}$ ]]
jq -e --arg version "${tag#v}" --arg sha "$revision" '.version == $version and .revision == $sha' "$work/events.release.json" > /dev/null

bash scripts/contracts/last-deployment.sh "$environment" --snapshot > "$work/before"
jq -c '.release' "$work/before" > "$work/deployed"
if [[ $(cat "$work/deployed") == null ]]; then
    [[ ${INITIAL_RELEASE:-false} == true ]] || { echo "No verified deployment baseline" >&2; exit 1; }
    baseline=(--initial)
else
    baseline=(--deployed "$work/deployed")
fi

topics=()
while read -r topic || [[ -n $topic ]]; do
    [[ -n $topic ]] && topics+=(--topic "$topic")
done < "$REGISTRY_CONFIG/required-topics"
[[ ${#topics[@]} -gt 0 ]]

[[ $REGISTRY_CONFIG == /* && $CONTRACTS_HOME == /* ]]
(
    unset GH_TOKEN
    cd "$CONTRACTS_HOME"
    .venv/bin/python -m src.registry --directory "$work" --manifest-sha256 "${digest#sha256:}" \
        --environment "$environment" --url "$REGISTRY_URL" \
        --publisher-tls "$REGISTRY_CONFIG/publisher" --reader-tls "$REGISTRY_CONFIG/reader" \
        --bindings "$REGISTRY_CONFIG/manifest" "${topics[@]}" "${baseline[@]}" \
        --snapshot-command "$REGISTRY_CONFIG/snapshot"
) > "$work/report"

jq -e --arg env "$environment" --slurpfile release "$work/events.release.json" \
    '.environment == $env and .release == $release[0] and (.subjects | length > 0)' "$work/report" > /dev/null
bash scripts/contracts/last-deployment.sh "$environment" --snapshot > "$work/after"
jq -en --slurpfile before "$work/before" --slurpfile after "$work/after" '
    if $before == $after then true else error("Deployment history changed during publication") end
' > /dev/null
cp "$work/report" "$destination"

if [[ -n ${GITHUB_OUTPUT:-} ]]; then
    digest=$(bash scripts/contracts/admission.sh "$work/after" "$work/report")
    printf 'admission=%s\n' "$digest" >> "$GITHUB_OUTPUT"
fi
