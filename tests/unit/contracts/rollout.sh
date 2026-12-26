set -euo pipefail
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
export PATH="$work:$PATH" GITHUB_REPOSITORY=test/infrastructure
export GITHUB_SHA=1234567890123456789012345678901234567890 RELEASE_TAG=v2.0.0
export ROLLOUT_HOME="$work" GH_TOKEN=stub

cat > "$work/gh" <<'STUB'
#!/usr/bin/env bash
set -eu
[[ $GH_TOKEN == stub ]]
cd "$ROLLOUT_HOME"
case "$*" in
    *deployments\?*)
        if [[ -e deployment ]]; then
            jq -s '[.]' deployment
        elif [[ $CASE == stale ]]; then
            echo '[[{"id":2,"environment":"prod","task":"deploy-contracts"}]]'
        else
            echo '[[]]'
        fi ;;
    */2/statuses*) echo '[[{"id":20,"state":"failure","created_at":"2026-12-01"}]]' ;;
    *'POST repos/test/infrastructure/deployments --input '*)
        jq -e 'select(.auto_merge == false) | . + {id: 1, sha: .ref}' "${!#}" > deployment
        cat deployment ;;
    *'POST repos/test/infrastructure/deployments/1/statuses --input -'*)
        jq -e 'select(.auto_inactive == false) | . + {id: 10, created_at: "2026-12-02"}' > latest
        jq -r .state latest >> log
        if [[ $CASE == lost && $(jq -r .state latest) == success ]]; then exit 1; fi
        cat latest ;;
    */1/statuses*)
        if [[ $CASE == conflict || ( $CASE == late && -e verified ) ]]; then
            jq '[[. + {id: 11}]]' latest
        else
            jq '[[.]]' latest
        fi ;;
    *) exit 1 ;;
esac
STUB

cat > "$work/rollout" <<'STUB'
#!/usr/bin/env bash
set -eu
[[ -z ${GH_TOKEN+x} && $1 == prod ]]
jq -e '.release.version == "2.0.0"' "$2" > /dev/null
echo rollout >> "$ROLLOUT_HOME/log"
[[ $CASE != partial ]]
STUB

cat > "$work/verify" <<'STUB'
#!/usr/bin/env bash
set -eu
[[ -z ${GH_TOKEN+x} && $1 == prod ]]
echo verify >> "$ROLLOUT_HOME/log"
touch "$ROLLOUT_HOME/verified"
[[ $CASE != unhealthy ]]
STUB
chmod +x "$work/gh" "$work/rollout" "$work/verify"

echo '{"release":null,"statuses":[]}' > "$work/snapshot"
echo '{"environment":"prod","release":{"version":"2.0.0"},"subjects":["directory"]}' > "$work/original"
digest=$(bash scripts/contracts/admission.sh "$work/snapshot" "$work/original")
for scenario in normal stale replaced wrong_env conflict late partial unhealthy lost; do
    export CASE=$scenario
    rm -f "$work/deployment" "$work/verified" "$work/latest"
    : > "$work/log"
    cp "$work/original" "$work/report"
    target=prod
    case "$scenario" in
        replaced) jq '.subjects = ["other"]' "$work/original" > "$work/report" ;;
        wrong_env) target=test ;;
    esac

    if bash scripts/contracts/deploy.sh "$target" "$work/report" "$digest" 2>"$work/error"; then
        [[ $scenario == normal ]]
    else
        [[ $scenario != normal ]] || { cat "$work/error"; exit 1; }
    fi

    log=$(paste -sd, "$work/log")
    case "$scenario" in
        stale|replaced|wrong_env) [[ ! -e $work/deployment && -z $log ]] ;;
        conflict) [[ $log == in_progress ]] ;;
        late) [[ $log == in_progress,rollout,verify ]] ;;
        partial) [[ $log == in_progress,rollout,failure ]] ;;
        unhealthy) [[ $log == in_progress,rollout,verify,failure ]] ;;
        normal|lost)
            [[ $log == in_progress,rollout,verify,success ]]
            jq -e --slurpfile report "$work/report" '.payload == $report[0]' "$work/deployment" > /dev/null
            rm "$work/report"
            [[ $(bash scripts/contracts/last-deployment.sh prod) == '{"version":"2.0.0"}' ]]
            ;;
    esac
done
