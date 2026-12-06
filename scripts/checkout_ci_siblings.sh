#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
ref="${GITHUB_HEAD_REF:-${GITHUB_REF_NAME:-main}}"
for repo in flare-im-transport flare-im-core-protocol flare-im-core-protocol-grpc \
    flare-im-plugin-sdk flare-im-plugin-runtime flare-im-notify-rules \
    flare-im-server-runtime flare-im-core-engine "$@"; do
    url="https://github.com/flare-im/$repo.git"
    git clone --depth 1 --branch "$ref" "$url" "../$repo" \
        || git clone --depth 1 "$url" "../$repo"
done
