set -euo pipefail

project="discord-monitoring-test-$$-$RANDOM"
export GRAFANA_ADMIN_PASSWORD="test-$RANDOM-$RANDOM-$RANDOM"
export PROMETHEUS_PORT=0 GRAFANA_PORT=0
export PROMETHEUS_TARGETS_DIR="$PWD/tests/integration/monitoring/targets"
compose=(docker compose -p "$project" -f docker_compose/grafana.yaml --profile monitoring)
trap '"${compose[@]}" down -v' EXIT

"${compose[@]}" up -d --wait --wait-timeout 120
"${compose[@]}" exec -T prometheus promtool check config /etc/prometheus/prometheus.yml
"${compose[@]}" cp tests/integration/monitoring/queues.test.yml prometheus:/tmp/queues.test.yml
"${compose[@]}" exec -T prometheus promtool test rules /tmp/queues.test.yml
prometheus="http://$("${compose[@]}" port prometheus 9090)"
grafana="http://$("${compose[@]}" port grafana 3000)"
datasource="$grafana/api/datasources/uid/discord-prometheus"

curl -fsS "$prometheus/-/ready"
curl -fsS -u "admin:$GRAFANA_ADMIN_PASSWORD" "$datasource" | grep -F '"isDefault":true' >/dev/null

for uid in discord-guild-worker discord-guild-queues discord-guild-inbox; do
    dashboard=$(curl -fsS -u "admin:$GRAFANA_ADMIN_PASSWORD" \
        "$grafana/api/dashboards/uid/$uid")
    jq -e '
        .meta.provisioned and .meta.folderTitle == "Guild" and
        ([.dashboard.panels[] | select(.type != "row")] |
            length > 0 and all(.datasource.uid == "discord-prometheus" and (.targets | length > 0)))
    ' <<< "$dashboard" >/dev/null

    queries=$(jq -r '.dashboard.panels[].targets[]?.expr' <<< "$dashboard")
    while IFS= read -r query; do
        query=${query//\$instance/.*}
        query=${query//\$queue/.*}
        query=${query//\$subscription/.*}
        query=${query//\$__rate_interval/1m}
        curl -fsSG -u "admin:$GRAFANA_ADMIN_PASSWORD" \
            "$grafana/api/datasources/proxy/uid/discord-prometheus/api/v1/query" \
            --data-urlencode "query=$query" | jq -e '.status == "success"' >/dev/null
    done <<< "$queries"
done

for attempt in {1..30}; do
    result=$(curl -fsSG -u "admin:$GRAFANA_ADMIN_PASSWORD" \
        "$grafana/api/datasources/proxy/uid/discord-prometheus/api/v1/query" \
        --data-urlencode 'query=count(up{job=~"discord-guild-worker|discord-guild-exporter|discord-guild-commands",instance="prometheus:9090"} == 1) == 3')
    if jq -e '.data.result | length == 1' <<< "$result" >/dev/null; then
        echo "Grafana reached the provisioned Prometheus source and all three test targets are up"
        exit 0
    fi
    sleep 1
done

echo "$result" >&2
exit 1
