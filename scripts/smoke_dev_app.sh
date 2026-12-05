#!/usr/bin/env bash
set -euo pipefail

if [[ $# != 10 ]]; then
    echo 'Usage: smoke_dev_app.sh CORE_API_URL CAPABILITY_URL CONTROL_ISSUER CONTROL_SUBJECT file:/CONTROL_KEY APP_ID APP_VERSION file:/APP_KEY APP_KID USER_ID' >&2
    exit 2
fi

core_api=$1
shift
if [[ "$core_api" != https://* && ! "$core_api" =~ ^http://127\.0\.0\.1:[0-9]+/?$ ]]; then
    echo 'Core API requires HTTPS or a loopback HTTP address' >&2
    exit 2
fi

root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root"
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
url="${core_api%/}/api/v1/conversations"

status=$(curl -q -sS --max-time 5 -o /dev/null -w '%{http_code}' "$url")
if [[ "$status" != 401 ]]; then
    echo "Expected HTTP 401 without a token, received $status" >&2
    exit 1
fi

token=$(RUSTC_WRAPPER= cargo run -q -p flare-dev-app -- "$@")
deadline=$((SECONDS + 30))
while (( SECONDS < deadline )); do
    status=$(printf 'Authorization: Bearer %s\n' "$token" | \
        curl -q -sS --max-time 5 -H @- -o "$work/conversations.json" -w '%{http_code}' "$url")
    if [[ "$status" == 200 ]]; then
        jq -e '.code == 0 and (.data | type == "object" and
            (if has("conversations") then (.conversations | type == "array") else true end))' \
            "$work/conversations.json" >/dev/null
        echo 'PASS: Core API rejected the anonymous request and accepted the provisioned application token.'
        exit 0
    fi
    case "$status" in
        401|503) sleep 1 ;; # Wait for the gateway to observe the new verification material.
        *) break ;;
    esac
done
echo "Core API did not admit the provisioned application token (HTTP $status)" >&2
exit 1
