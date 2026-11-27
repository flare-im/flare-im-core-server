#!/usr/bin/env bash
# Core 保持通用：已跟踪文件（内容与文件名）里不得出现退役的业务词（naming.md §1，不区分大小写）。
#
# 词写成字符类，脚本自己不命中；按路径只放行内置的第三方 swagger-ui 包。
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

word='s[o]cial'
allowed_files='^flare-admin-gateway/assets/swagger-ui/swagger-ui-bundle\.js$'

files="$(git ls-files | grep -Ev "$allowed_files" || true)"
names="$(printf '%s\n' "$files" | grep -i "$word" || true)"
hits="$(printf '%s\n' "$files" | tr '\n' '\0' | xargs -0 grep -InHi "$word" -- 2>/dev/null \
  || true)"

if [ -n "$names$hits" ]; then
  echo "FAIL: Core 不得出现退役业务词（改用 IM Server、IM SDK 或业务层）："
  [ -z "$names" ] || printf '%s\n' "$names" | sed 's/^/    file name: /'
  [ -z "$hits" ] || printf '%s\n' "$hits" | sed 's/^/    /'
  exit 1
fi
echo "OK: 已跟踪文件里没有退役业务词"
