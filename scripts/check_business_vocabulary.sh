#!/usr/bin/env bash
# Core 保持通用：已跟踪文件（内容与文件名）里不得出现业务词 social（不区分大小写）。
#
# 只放行：插件协议里留到下一波改名的四个名字；第三方取值（Getui 鸿蒙通道的 category "SOCIAL"）；
# 按路径放行内置的第三方 swagger-ui 包与本脚本。
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

allowed_tokens='FLARE_PLUGIN_RESOURCE_SOCIAL_GROUP_URL|social_group_authority|social\.group\.member\.read|SocialGroupMemberRead|"category": "SOCIAL"'
allowed_files='^(flare-admin-gateway/assets/swagger-ui/swagger-ui-bundle\.js|scripts/check_business_vocabulary\.sh)$'

files="$(git ls-files | grep -Ev "$allowed_files" || true)"
names="$(printf '%s\n' "$files" | grep -i social || true)"
hits="$(printf '%s\n' "$files" | tr '\n' '\0' | xargs -0 grep -InHi social -- 2>/dev/null \
  | sed -E "s/$allowed_tokens//g" | grep -i social || true)"

if [ -n "$names$hits" ]; then
  echo "FAIL: Core 不得出现业务词 social（改用 IM Server、IM SDK 或业务层）："
  [ -z "$names" ] || printf '%s\n' "$names" | sed 's/^/    file name: /'
  [ -z "$hits" ] || printf '%s\n' "$hits" | sed 's/^/    /'
  exit 1
fi
echo "OK: 已跟踪文件里没有业务词 social"
