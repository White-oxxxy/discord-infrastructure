set -euo pipefail
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
export PATH="$work:$PATH" GITHUB_REPOSITORY=test/infrastructure
cat > "$work/gh" <<'STUB'
#!/usr/bin/env bash
set -eu
case "$*" in
    *deployments\?*)
        case "$CASE" in
            empty) echo '[[]]' ;;
            offline) exit 1 ;;
            *) echo '[[{"id":4,"environment":"test","task":"deploy-contracts","payload":{"release":{"version":"4"}}},{"id":3,"environment":"prod","task":"deploy-contracts","payload":{"release":{"version":"3"}}}],[{"id":2,"environment":"prod","task":"deploy-contracts","payload":{"release":{"version":"2"}}},{"id":1,"environment":"prod","task":"deploy-contracts","payload":{"release":{"version":"1"}}}]]' ;;
        esac ;;
    */3/statuses*)
        case "$CASE" in
            running) echo '[[{"id":30,"state":"in_progress","created_at":"2026-12-04"}]]' ;;
            missing) echo '[[]]' ;;
            malformed) echo '[[{"id":30,"state":"success"}]]' ;;
            *) echo '[[{"id":30,"state":"failure","created_at":"2026-12-04"}]]' ;;
        esac ;;
    */2/statuses*) echo '[[{"id":22,"state":"success","created_at":"2026-12-03"}],[{"id":20,"state":"pending","created_at":"2026-12-01"}]]' ;;
    */1/statuses*) echo '[[{"id":10,"state":"success","created_at":"2026-12-02"}]]' ;;
    *) exit 1 ;;
esac
STUB
chmod +x "$work/gh"
script=scripts/contracts/last-deployment.sh
[[ $(CASE=empty bash "$script" prod) == null ]]
[[ $(CASE=normal bash "$script" prod) == '{"version":"2"}' ]]
for scenario in running offline missing malformed; do
    if CASE=$scenario bash "$script" prod 2>/dev/null; then
        exit 1
    fi
done
