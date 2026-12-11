#!/usr/bin/env bash
# Sets up a signed release and a healthy deployment through the production registry RPCs.
# See scripts/README.md for the disposable storage and signing prerequisites.
set -uo pipefail

GREEN='\033[0;32m'; RED='\033[0;31m'; YELLOW='\033[1;33m'; NC='\033[0m'

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
CAPABILITY_ADDR="${CAPABILITY_ADDR:-127.0.0.1:50110}"
PLUGIN_ADDR="${PLUGIN_ADDR:-127.0.0.1:7803}"
case "$PLUGIN_ADDR" in
  127.0.0.1:*) ;;
  *) echo 'PLUGIN_ADDR must use 127.0.0.1 for this plaintext fixture' >&2; exit 2 ;;
esac
PLUGIN_URL="http://$PLUGIN_ADDR"
USER_ID="${PLUGIN_USER:-smoke-alice}"
STEP_TIMEOUT="${PLUGIN_SMOKE_TIMEOUT:-60}"
CAPABILITY_ID="example.echo.say"
PLUGIN_ID="flare-smoke-echo"
DEPLOYMENT_ID="echo-smoke"
PUBLISHER_ID="flare-examples"
PUBLISHER_KID="plugin-smoke-publisher"
STAGING="http://127.0.0.1:29000"
CALL_KEY_ID="plugin-smoke"
HOST="$ROOT/../flare-im-plugin-runtime/flare-im-plugin-host"
MANIFEST_TEMPLATE="$ROOT/scripts/smoke_plugin_lifecycle.manifest.json"
LOG_DIR="$ROOT/logs/plugin-smoke"
TOTAL=6

# ---- --prepare：启动 Core 之前现生成夹具密钥 --------------------------------

if [ "${1:-}" = "--prepare" ]; then
  dir="${2:-}"
  if [ -z "$dir" ]; then
    echo "用法：$0 --prepare DIR" >&2
    exit 2
  fi
  command -v openssl >/dev/null 2>&1 || { echo "需要 openssl" >&2; exit 2; }
  mkdir -p "$dir" && chmod 700 "$dir" || exit 2
  dir="$(cd "$dir" && pwd)"
  if [ -n "$(ls -A "$dir")" ]; then
    echo "Use an empty fixture directory" >&2
    exit 2
  fi
  (
    umask 077
    for key in control call application publisher registry runtime; do
      openssl genpkey -algorithm Ed25519 -out "$dir/$key.pem" || exit 2
    done
  ) || exit 2
  # Ed25519 的 PKCS#8 DER 固定 48 字节（16 字节前缀 + 32 字节种子），下面按这个取种子。
  if [ "$(openssl pkey -in "$dir/call.pem" -outform DER 2>/dev/null | wc -c | tr -d ' ')" != 48 ]; then
    echo "openssl 输出的不是 48 字节的 Ed25519 PKCS#8 私钥" >&2
    exit 2
  fi
  control_public="$(openssl pkey -in "$dir/control.pem" -pubout 2>/dev/null)"
  # 调用票据的签名钥是 32 字节 Ed25519 种子（base64），即 PKCS#8 DER 的最后 32 字节。
  call_seed="$(openssl pkey -in "$dir/call.pem" -outform DER 2>/dev/null | tail -c 32 | openssl base64 -A)"
  for key in publisher runtime; do
    openssl pkey -in "$dir/$key.pem" -pubout -outform DER | tail -c 32 |
      openssl base64 -A > "$dir/$key.b64" || exit 2
  done
  # Capability accepts an SPKI document encoded in base64 for each named staff key.
  registry_public="$(openssl pkey -in "$dir/registry.pem" -pubout -outform DER | openssl base64 -A)"
  [ -n "$registry_public" ] || exit 2
  if [ -z "$control_public" ] || [ "${#call_seed}" -ne 44 ]; then
    echo "读取夹具密钥失败" >&2
    exit 2
  fi
  (
    umask 077
    {
      printf "FLARE_CORE_CONTROL_ISSUER_PUBLIC_KEY='%s'\n" "$control_public"
      printf "FLARE_CORE__SERVICES__CAPABILITY__CONTROL_ISSUERS='%s'\n" '[{issuer="local-control",public_key="env:FLARE_CORE_CONTROL_ISSUER_PUBLIC_KEY",grants=[{subject="plugin-projector",audience="flare-core-projection",operations=["/flare.control.v1.AppProjectionService/UpsertPlugins"],apps=["*"]},{subject="smoke-provisioner",audience="flare-core-projection",operations=["/flare.control.v1.AppProjectionService/UpsertApp"],apps=["0"]},{subject="smoke-provisioner",audience="flare-core-application-token-publisher",operations=["/flare.control.v1.ApplicationTokenProjectionService/RegisterVerificationKey"],apps=["0"]},{subject="runner:smoke:local",audience="flare-core-projection",operations=["flare.extension.v1.plugin_runner.list_assignments","flare.extension.v1.plugin_runner.report_deployment"],apps=["*"],deployment_scope=true}]}]'
      printf "FLARE_CORE__SERVICES__CAPABILITY__PLUGIN__CALL_KEY_ID='%s'\n" "$CALL_KEY_ID"
      printf "FLARE_CORE_PLUGIN_CALL_SIGNING_KEY='%s'\n" "$call_seed"
      printf "FLARE_CORE_PLUGIN_PUBLISHER_KEYS='[{\"key_id\":\"%s\",\"publisher_id\":\"%s\",\"public_key_base64\":\"%s\"}]'\n" \
        "$PUBLISHER_KID" "$PUBLISHER_ID" "$(cat "$dir/publisher.b64")"
      printf "FLARE_CORE__SERVICES__CAPABILITY__INTERNAL_CTX_PUBLIC_KEYS='file:%s/registry-keys.json'\n" "$dir"
      printf '%s\n' 'FLARE_CORE__SERVICES__CAPABILITY__PLUGIN__PACKAGE_REGISTRATION_ENABLED=true' \
        'FLARE_CORE__SERVICES__CAPABILITY__PLUGIN__ALLOW_INSECURE_LOCAL=true' \
        'FLARE_CORE__SERVICES__CAPABILITY__PLUGIN__PACKAGE_STAGING=plugin_smoke' \
        "FLARE_CORE__RESOURCES__OBJECT_STORAGE__PLUGIN_SMOKE__ENDPOINT='$STAGING'" \
        'FLARE_CORE__RESOURCES__OBJECT_STORAGE__PLUGIN_SMOKE__BUCKET=flare-plugin-smoke' \
        'FLARE_CORE__RESOURCES__OBJECT_STORAGE__PLUGIN_SMOKE__REGION=us-east-1' \
        'FLARE_CORE__RESOURCES__OBJECT_STORAGE__PLUGIN_SMOKE__ACCESS_KEY=env:FLARE_CORE_S3_ACCESS_KEY' \
        'FLARE_CORE__RESOURCES__OBJECT_STORAGE__PLUGIN_SMOKE__SECRET_KEY=env:FLARE_CORE_S3_SECRET_KEY' \
        'FLARE_CORE__RESOURCES__OBJECT_STORAGE__PLUGIN_SMOKE__PATH_STYLE=true'
    } > "$dir/core.env"
    printf '{"admin-gateway":"%s"}\n' "$registry_public" > "$dir/registry-keys.json"
  ) || exit 2
  echo "夹具密钥已生成：${dir}（启动 Core 前 set -a; . $dir/core.env; set +a）"
  exit 0
fi

# Provision only the disposable Nightly PostgreSQL instance and RustFS bucket.
if [ "${1:-}" = "--provision-storage" ]; then
  dir="${2:?fixture directory required}"
  [ -f "$dir/core.env" ] || exit 2
  [ "${PGHOST:-}" = 127.0.0.1 ] && [ "${PGPORT:-}" = 25432 ] && [ "${PGDATABASE:-}" = postgres ] ||
    { echo "Connect to the disposable Nightly PostgreSQL instance" >&2; exit 2; }
  (
    set -e
    umask 077
    password="$(openssl rand -hex 24)"
    PLUGIN_SMOKE_DB_PASSWORD="$password" psql -q -X -v ON_ERROR_STOP=1 <<'SQL'
\getenv plugin_password PLUGIN_SMOKE_DB_PASSWORD
CREATE ROLE flare_plugin_smoke LOGIN PASSWORD :'plugin_password';
CREATE DATABASE flare_plugin_smoke;
SQL
    PGDATABASE=flare_plugin_smoke psql -q -X -v ON_ERROR_STOP=1 \
      -v runtime_role=flare_plugin_smoke -f "$HOST/initial/runtime.sql" -f "$HOST/initial/grants.sql"
    printf "FLARE_PLUGIN_RUNTIME_DATABASE_URL='postgresql://flare_plugin_smoke:%s@%s:%s/flare_plugin_smoke'\n" \
      "$password" "$PGHOST" "$PGPORT" > "$dir/plugin.env"
    auth="${FLARE_CORE_S3_ACCESS_KEY:-rustfsadmin}:${FLARE_CORE_S3_SECRET_KEY:-rustfsadmin}"
    if ! curl --max-time 15 -fsS --aws-sigv4 'aws:amz:us-east-1:s3' --user "$auth" --head "$STAGING/flare-plugin-smoke"; then
      curl --max-time 15 -fsS --aws-sigv4 'aws:amz:us-east-1:s3' --user "$auth" -X PUT "$STAGING/flare-plugin-smoke"
    fi
  )
  exit $?
fi

pass=0; fail=0
plugin_pid=""

note_pass() { pass=$((pass+1)); echo -e "  ${GREEN}✓${NC} $1"; }
note_fail() { fail=$((fail+1)); echo -e "  ${RED}✗${NC} $1"; [ -n "${2:-}" ] && echo "      $2"; }
abort() { echo -e "${RED}✗ $1${NC}"; [ -n "${2:-}" ] && echo "  $2"; exit 1; }

cleanup() {
  for pid in $plugin_pid; do
    kill "$pid" 2>/dev/null
    wait "$pid" 2>/dev/null
  done
}
trap cleanup EXIT

# ---- 前置检查：缺什么就明说缺什么，不静默跳过 ------------------------------

DIR="${PLUGIN_SMOKE_DIR:-}"
if [ -z "$DIR" ] || [ ! -f "$DIR/core.env" ] || [ ! -f "$DIR/plugin.env" ]; then
  abort "缺少夹具目录（PLUGIN_SMOKE_DIR）" \
    "先准备签名与 Nightly 存储，见 scripts/README.md"
fi
DIR="$(cd "$DIR" && pwd)"
CELL_KEY="${FLARE_INTERNAL_CTX_KEY_DIR:-$ROOT/logs/.dev-internal-context}/private.pem"
[ -f "$CELL_KEY" ] || abort "找不到 Cell 私钥 $CELL_KEY" "它由 ./scripts/start_server.sh 生成"
for tool in openssl nc python3 cargo; do
  command -v "$tool" >/dev/null 2>&1 || abort "缺少 $tool"
done
if ! nc -z "${CAPABILITY_ADDR%%:*}" "${CAPABILITY_ADDR##*:}" 2>/dev/null; then
  abort "capability 服务未在 $CAPABILITY_ADDR 监听" "先起 Core：./scripts/start_server.sh"
fi

# 与 start_server.sh 一样按 cargo 的实际产物目录找二进制（上层 .cargo/config.toml 可能改了它）。
target_dir="$(cd "$ROOT" && cargo metadata --format-version 1 --no-deps 2>/dev/null |
  python3 -c 'import json,sys; print(json.load(sys.stdin)["target_directory"])' 2>/dev/null)"
[ -n "$target_dir" ] || abort "cargo metadata 读不出产物目录"
PLUGIN_BIN="$target_dir/debug/examples/echo_plugin"
CONTROL_BIN="$target_dir/debug/examples/capability_dev_control"
[ -x "$PLUGIN_BIN" ] && [ -x "$CONTROL_BIN" ] ||
  abort "Build the echo_plugin and capability_dev_control examples first"
set -a
. "$DIR/plugin.env" || abort "Cannot read the fixture database settings"
set +a
MANIFEST="$DIR/manifest.json"
python3 - "$MANIFEST_TEMPLATE" "$MANIFEST" "$PLUGIN_BIN" <<'PYTHON' || exit 2
import hashlib
import json
import sys
from pathlib import Path

template, manifest, binary = map(Path, sys.argv[1:])
release = json.loads(template.read_text())
with binary.open("rb") as executable:
    release["artifact"]["digest"] = "sha256:" + hashlib.file_digest(executable, "sha256").hexdigest()
manifest.write_text(json.dumps(release))
PYTHON
openssl pkeyutl -sign -rawin -inkey "$DIR/publisher.pem" -in "$MANIFEST" |
  openssl base64 -A > "$DIR/signature.b64" || abort "Cannot sign the smoke manifest"

APP="plugin-smoke-$(openssl rand -hex 6)"
CAPABILITY_URL="http://$CAPABILITY_ADDR"
mkdir -p "$LOG_DIR" "$DIR/echo-config" || exit 2

control() { "$CONTROL_BIN" "$@" 2>&1; }
project() {
  local key="$1"; shift
  control project --capability "$CAPABILITY_URL" --control-key "$key" --app "$APP" \
    --manifest "$MANIFEST" "$@"
}
dispatch() {
  control dispatch --capability "$CAPABILITY_URL" --cell-key "$CELL_KEY" --app "$APP" \
    --user "$USER_ID" --operation "$CAPABILITY_ID" --payload '{"text":"lifecycle-ready"}'
}
# 投影缺席、撤销与租约到期，核心都按平台错误码拒绝，命令不到插件。
refused_as_unusable() {
  echo "$1" | grep -qE '^refused code=PermissionDenied reason=PLUGIN_(NOT_INSTALLED|DISABLED) '
}
dispatched_by_plugin() {
  echo "$1" | grep -q "^dispatched success=true plugin_id=$PLUGIN_ID .*lifecycle-ready"
}

echo -e "${YELLOW}能力插件生命周期冒烟（$TOTAL 步，应用 ${APP}）${NC}"

# ---- 1. 起插件，部署由运维放进运行池，样例扮演运行器回报地址，进程自己不登记 ----------

call_public="$(openssl pkey -in "$DIR/call.pem" -pubout -outform DER 2>/dev/null | tail -c 32 | openssl base64 -A)"
FLARE_PLUGIN_ECHO__SERVICES__ECHO__LISTEN="$PLUGIN_ADDR" \
FLARE_PLUGIN_ECHO__PRODUCT__MANIFEST_PATH="$MANIFEST" \
FLARE_PLUGIN_ECHO__PRODUCT__GRPC_AUTHORITY="$PLUGIN_URL" \
FLARE_PLUGIN_ECHO__PRODUCT__ALLOW_INSECURE_LOCAL=true \
FLARE_PLUGIN_ECHO__PRODUCT__DEPLOYMENT_ID="$DEPLOYMENT_ID" \
FLARE_PLUGIN_ECHO__PRODUCT__PUBLISHER__ID="$PUBLISHER_ID" \
FLARE_PLUGIN_ECHO__PRODUCT__PUBLISHER__KEY_ID="$PUBLISHER_KID" \
FLARE_PLUGIN_PUBLISHER_PUBLIC_KEY="$(cat "$DIR/publisher.b64")" \
FLARE_PLUGIN_MANIFEST_SIGNATURE="$(cat "$DIR/signature.b64")" \
FLARE_PLUGIN_CALL_PUBLIC_KEYS="[{\"key_id\":\"$CALL_KEY_ID\",\"public_key_base64\":\"$call_public\"}]" \
  "$PLUGIN_BIN" --config "$DIR/echo-config" >"$LOG_DIR/plugin.log" 2>&1 &
plugin_pid=$!

for _ in $(seq 1 "$STEP_TIMEOUT"); do
  nc -z "${PLUGIN_ADDR%:*}" "${PLUGIN_ADDR##*:}" 2>/dev/null && break
  kill -0 "$plugin_pid" 2>/dev/null || break
  sleep 1
done
if nc -z "${PLUGIN_ADDR%:*}" "${PLUGIN_ADDR##*:}" 2>/dev/null; then
  registration="$(control register --capability "$CAPABILITY_URL" --registry-key "$DIR/registry.pem" \
    --manifest "$MANIFEST" --server "$PLUGIN_BIN" --publisher-kid "$PUBLISHER_KID" --signature "$DIR/signature.b64" \
    --app "$APP" --address "$PLUGIN_URL" --deployment "$DEPLOYMENT_ID" --staging "$STAGING" \
    --control-key "$DIR/control.pem" --runtime-public-key "$DIR/runtime.b64")" ||
    abort "签名包、部署、运行器回报或应用配置登记失败" "$registration"
  note_pass "插件在监听，签名包、部署和应用配置已登记，运行器已回报地址"
else
  note_fail "插件未能在 ${STEP_TIMEOUT}s 内监听" "插件日志：$(tail -2 "$LOG_DIR/plugin.log" 2>/dev/null)"
  echo -e "\n${RED}❌ 后续步骤依赖插件在线，中止${NC}"
  exit 1
fi

# ---- 2. 没有授权投影时应被拒 -----------------------------------------------------
#
# 反向断言：部署在线不授予调用权。少了它，就算授权判断被误删，这个冒烟也照样全绿。

denied="$(dispatch)"
if refused_as_unusable "$denied"; then
  note_pass "控制面未下发授权投影时调用被拒"
else
  note_fail "没有授权投影却调通了——授权校验可能失效" "$denied"
fi

# ---- 3. 控制面下发授权投影 -----------------------------------------------------------
#
# 先用一把别的密钥签：核心只信任配置给它的那把平台公钥，这一份必须被拒。

openssl genpkey -algorithm Ed25519 -out "$LOG_DIR/stranger.pem" 2>/dev/null
forged="$(project "$LOG_DIR/stranger.pem" --version 1)"
rm -f "$LOG_DIR/stranger.pem"
granted="$(project "$DIR/control.pem" --version 1)"
if ! echo "$forged" | grep -q "^refused code=Unauthenticated"; then
  note_fail "别的密钥签的授权投影没有被拒——核心可能没在验平台签名" "$forged"
elif echo "$granted" | grep -q "^projected accepted=true current_version=1"; then
  note_pass "平台签名、带租约的授权投影被接受（别的密钥签的被拒）"
else
  note_fail "授权投影没有被接受" "$granted"
fi

# ---- 4. 经核心 Dispatch，结果应来自插件 -----------------------------------------------
#
# 核心按投影找到插件、签一张调用票据；插件验过票据才执行，验不过核心拿不到结果。

for _ in $(seq 1 "$STEP_TIMEOUT"); do
  result="$(dispatch)"
  dispatched_by_plugin "$result" && break
  sleep 1
done
if dispatched_by_plugin "$result"; then
  note_pass "经核心 Dispatch 调通插件（插件验过调用票据）"
else
  note_fail "Dispatch 未拿到插件的结果" "${result}；插件日志：$(tail -2 "$LOG_DIR/plugin.log" 2>/dev/null)"
fi

# ---- 5. 撤销后应被拒 ---------------------------------------------------------------

revoked="$(project "$DIR/control.pem" --version 2 --revoked)"
after_revoke="$(dispatch)"
if ! echo "$revoked" | grep -q "^projected accepted=true current_version=2"; then
  note_fail "撤销投影没有被接受" "$revoked"
elif refused_as_unusable "$after_revoke"; then
  note_pass "控制面撤销授权后调用被拒"
else
  note_fail "撤销后仍能调用" "$after_revoke"
fi

# ---- 6. 租约到期后应被拒 -----------------------------------------------------------
#
# 重新授权、只给 5 秒租约：到期前调得通，到期后控制面没续约，核心不再认这份投影。

if [ "${PLUGIN_SMOKE_SKIP_SHORT_LEASE:-0}" = 1 ]; then
  echo "BLOCKED: short lease requires synchronized host and container clocks"
  TOTAL=5
else
  leased="$(project "$DIR/control.pem" --version 3 --lease-secs 5)"
  before_expiry="$(dispatch)"
  sleep 6
  after_expiry="$(dispatch)"
  if ! echo "$leased" | grep -q "^projected accepted=true current_version=3"; then
    note_fail "短租约投影没有被接受" "$leased"
  elif ! dispatched_by_plugin "$before_expiry"; then
    note_fail "重新授权后、租约到期前没有调通" "$before_expiry"
  elif grep -q '^refused code=Unavailable reason=PLUGIN_PROJECTION_LAPSED message=' <<< "$after_expiry"; then
    note_pass "授权租约到期后调用被拒（到期前调得通）"
  else
    note_fail "租约到期后未观察到预期的投影过期拒绝" "$after_expiry"
  fi
fi

echo ""
if [ "$fail" -eq 0 ] && [ "$pass" -eq "$TOTAL" ]; then
  echo -e "${GREEN}✅ 能力插件生命周期：$pass/$TOTAL 项已验证${NC}"
  exit 0
fi
echo -e "${RED}❌ $fail 项失败（共 $TOTAL 项）${NC}"
echo "   日志：$LOG_DIR"
exit 1
