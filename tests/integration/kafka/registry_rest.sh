set -euo pipefail
url=https://registry-secure:8443
response=$(mktemp)
trap 'rm -f "$response"' EXIT
schema='{"schemaType":"PROTOBUF","schema":"syntax = \"proto3\"; message Sample { string value = 1; }"}'
subject=discord.test.v1-Sample

check() {
    local expected=$1 role=$2 method=$3 path=$4 code
    shift 4
    code=$(curl -sS --path-as-is --max-time 10 --cacert "/clients/$role/ca.pem" \
        --cert "/clients/$role/cert.pem" --key "/clients/$role/key.pem" \
        -o "$response" -w '%{http_code}' -X "$method" -H 'Content-Type: application/vnd.schemaregistry.v1+json' \
        "$url/$path" "$@")
    if [[ $code != "$expected" ]]; then
        echo "$role $method $path returned $code, expected $expected" >&2
        exit 1
    fi
}

if curl -sS --max-time 5 http://registry-secure:8081/subjects; then
    exit 1
fi
if curl -sS --max-time 5 --cacert /clients/publisher/ca.pem "$url/schemas/ids/1"; then
    exit 1
fi
check 200 publisher GET config
grep -Fq '"compatibilityLevel":"BACKWARD_TRANSITIVE"' "$response"
check 404 publisher GET "config/$subject"
grep -Fq '"error_code":40408' "$response"
check 403 publisher GET config/foreign
check 403 publisher PUT "config/$subject" -d '{"compatibility":"NONE"}'
check 200 publisher POST "subjects/$subject/versions?normalize=False" -d "$schema"
check 200 publisher POST "compatibility/subjects/$subject/versions/latest" -d "$schema"
check 403 publisher POST subjects/foreign/versions -d "$schema"
for role in guild-consumer guild-outbox analytics collector publisher; do
    check 200 "$role" GET schemas/ids/1
    check 200 "$role" GET "subjects/$subject/versions/1"
    check 200 "$role" POST "subjects/$subject?normalize=False&deleted=False" -d "$schema"
    check 403 "$role" DELETE "subjects/$subject"
    check 403 "$role" PUT config -d '{"compatibility":"NONE"}'
    check 403 "$role" PUT mode -d '{"mode":"READONLY"}'
    if [[ $role != publisher ]]; then
        check 403 "$role" GET config
        check 403 "$role" GET "config/$subject"
        check 403 "$role" POST "compatibility/subjects/$subject/versions" -d "$schema"
        check 403 "$role" POST "subjects/$subject/versions" -d "$schema" \
            -H 'X-Forwarded-Client-Cert: URI=spiffe://discord.local/registry/publisher'
        check 403 "$role" POST "compatibility/subjects/$subject/versions/latest" -d "$schema"
    fi
done
for path in "subjects/$subject%2Fversions" "subjects/$subject/versions?normalize=true" \
    "subjects/$subject//versions" "contexts/.test/subjects/$subject/versions" "subjects/$subject;versions"; do
    check 403 guild-outbox POST "$path" -d "$schema"
done

second='{"schemaType":"PROTOBUF","schema":"syntax = \"proto3\"; message Sample { string label = 2; }"}'
third='{"schemaType":"PROTOBUF","schema":"syntax = \"proto3\"; message Sample { int64 id = 1; string label = 2; }"}'
check 200 publisher POST "subjects/$subject/versions" -d "$second"
check 200 publisher POST "compatibility/subjects/$subject/versions/2" -d "$third"
grep -Fq '"is_compatible":true' "$response"
check 200 publisher POST "compatibility/subjects/$subject/versions" -d "$third"
grep -Fq '"is_compatible":false' "$response"
check 409 publisher POST "subjects/$subject/versions" -d "$third"
check 404 publisher GET "subjects/$subject/versions/3"
