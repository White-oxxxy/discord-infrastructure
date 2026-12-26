set -euo pipefail
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
export PATH="$work:$PATH" GITHUB_REPOSITORY=test/infrastructure
export CONTRACTS_HOME="$work" REGISTRY_CONFIG="$work" REGISTRY_URL=https://registry.test
export GH_TOKEN=stub INITIAL_RELEASE=true
export GITHUB_OUTPUT="$work/output"
mkdir -p "$work/.venv/bin"
echo directory > "$work/required-topics"

cat > "$work/gh" <<'STUB'
#!/usr/bin/env bash
set -eu
[[ $GH_TOKEN == stub ]]
sha=$(printf '%040d' 1)
case "$*" in
    *releases/tags/*)
        printf '{"tag_name":"v2.0.0","immutable":true,"assets":[{"name":"events.release.json","digest":"sha256:%064d"}]}' 1 ;;
    'release download '*)
        printf '{"version":"2.0.0","revision":"%s"}' "$sha" > "${!#}/events.release.json" ;;
    *commits/*) echo "$sha" ;;
    *deployments\?*)
        if [[ -f $CONTRACTS_HOME/published && $CASE == offline ]]; then
            exit 1
        fi
        if [[ $CASE == initial ]]; then
            echo '[[]]'
        else
            echo '[[{"id":1,"environment":"prod","task":"deploy-contracts","payload":{"release":{"version":"1.0.0"}}}]]'
        fi ;;
    */1/statuses*)
        id=1
        if [[ -f $CONTRACTS_HOME/published && $CASE == replaced ]]; then id=2; fi
        printf '[[{"id":%d,"state":"success","created_at":"2026-12-03T00:00:00Z"}]]' "$id" ;;
    *) exit 1 ;;
esac
STUB

cat > "$work/.venv/bin/python" <<'STUB'
#!/usr/bin/env bash
set -eu
[[ -z ${GH_TOKEN+x} && $3 == --directory ]]
if [[ $CASE == initial ]]; then
    [[ $* == *--initial* ]]
else
    [[ $* == *--deployed* ]]
    jq -e '.version == "1.0.0"' "$4/deployed" > /dev/null
fi
touch published
jq '{release: ., environment: "prod", subjects: ["directory"]}' "$4/events.release.json"
STUB
chmod +x "$work/gh" "$work/.venv/bin/python"

for scenario in initial stable replaced offline; do
    rm -f "$work/published"
    : > "$GITHUB_OUTPUT"
    report="$work/$scenario.json"
    if CASE=$scenario bash scripts/contracts/publish.sh v2.0.0 prod "$report" 2>"$work/error"; then
        [[ $scenario == initial || $scenario == stable ]]
        jq -e '.release.version == "2.0.0"' "$report" > /dev/null
        CASE=$scenario bash scripts/contracts/last-deployment.sh prod --snapshot > "$work/snapshot"
        digest=$(bash scripts/contracts/admission.sh "$work/snapshot" "$report")
        [[ $(cat "$GITHUB_OUTPUT") == "admission=$digest" ]]
    else
        [[ $scenario == replaced || $scenario == offline ]] || { cat "$work/error"; exit 1; }
        [[ -f $work/published && ! -e $report && ! -s $GITHUB_OUTPUT ]]
        if [[ $scenario == replaced ]]; then
            grep -q 'Deployment history changed' "$work/error"
        fi
    fi
done
