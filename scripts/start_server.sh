#!/bin/bash
# 启动 Flare IM Core 所有服务模块
#
# 使用方法:
#   ./scripts/start_server.sh [single|multi] [trace|debug]
#   - single: 启动单网关模式（默认，仅启动一个 access-gateway 实例）
#   - multi:  启动多网关模式（启动多个 access-gateway 实例）
#   - trace|debug: 第二参数，全量跟踪（RUST_LOG=trace；debug 为历史别名，仅排障）
#   - 默认: 未设置环境变量 RUST_LOG 时使用「业务 info + 第三方降噪」，避免 logs/ 暴涨
#
# Hook 配置档（推荐专用脚本）：
#   ./scripts/start_server_core.sh    — config/hooks.core.toml，不注册业务 Hook
#   FLARE_HOOKS_PROFILE=core ./scripts/start_server.sh ...
#   业务 Hook：FLARE_CORE__SERVICES__MESSAGE_INGEST__HOOK_CONFIG=<业务服务端的 Hook 注册文件> ./scripts/start_server.sh ...
#
# 配置：每个进程都以 --config config/ 启动（类型化配置树，见 config/README.md）；非密钥覆盖用
# FLARE_CORE__<PATH>，密钥写进不提交的 logs/dev.env（本脚本生成，可 source 后跑 <bin> --config config --check-config）。

set -e

# 降低本地 dev Consul 429（multi 模式走 Consul）：共享 discover 缓存 + 拉长刷新间隔（可被环境变量覆盖；
# 导出后所有服务进程继承）。
# 注册心跳由 registry.ttl_secs 推出，不再有单独的变量。
export FLARE_CORE__REGISTRY__REFRESH_INTERVAL_SECS="${FLARE_CORE__REGISTRY__REFRESH_INTERVAL_SECS:-90}"
export FLARE_CORE__REGISTRY__DISCOVER_CACHE_TTL_SECS="${FLARE_CORE__REGISTRY__DISCOVER_CACHE_TTL_SECS:-15}"

# 本地基础设施必须直连，避免系统 HTTP 代理拦截 localhost。
IM_CORE_NO_PROXY='localhost,127.0.0.1,::1'
export NO_PROXY="${NO_PROXY:+$NO_PROXY,}$IM_CORE_NO_PROXY"
export no_proxy="${no_proxy:+$no_proxy,}$IM_CORE_NO_PROXY"

# 颜色输出

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m' # No Color

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
LOGS_DIR="$PROJECT_ROOT/logs"
LOG_PYTHON="$(command -v python3 || true)"
if [ -z "$LOG_PYTHON" ]; then
  echo "python3 not found: scripts/lib/rotating_service.py needs it to write bounded service logs" >&2
  exit 1
fi
ROTATING_SERVICE="$SCRIPT_DIR/lib/rotating_service.py"

cleanup_launchctl_dev_labels() {
    if ! command -v launchctl >/dev/null 2>&1; then
        return 0
    fi

    local label suffix
    for suffix in debug release dev; do
        for label in \
            flare-signaling-online \
            flare-signaling-route \
            flare-capability \
            flare-conversation \
            flare-message-ingest \
            flare-message-orchestrator \
            flare-storage-writer \
            flare-storage-reader \
            flare-sync-orchestrator \
            flare-push-proxy \
            flare-push-server \
            flare-push-worker \
            flare-media \
            flare-api-gateway \
            flare-access-gateway \
            flare-access-gateway-beijing-1 \
            flare-access-gateway-shanghai-1; do
            launchctl remove "$label-$suffix" >/dev/null 2>&1 || true
        done
    done
}

echo -e "${YELLOW}🧹 清理本地 launchctl debug/release/dev 残留任务...${NC}"
cleanup_launchctl_dev_labels
echo -e "${GREEN}   ✓ 清理完成${NC}"
echo ""

# Hook 配置档（可选）：core=无业务 Hook
if [ -n "${FLARE_HOOKS_PROFILE:-}" ]; then
    # shellcheck source=lib/hooks_profile.sh
    source "$SCRIPT_DIR/lib/hooks_profile.sh"
    if flare_im_activate_hooks_profile "$FLARE_HOOKS_PROFILE" "$PROJECT_ROOT"; then
        echo -e "${BLUE}🔗 Hook 配置档: ${FLARE_HOOKS_PROFILE} → config/hooks.toml${NC}"
    else
        exit 1
    fi
fi

# 服务目录名（logs/pid 前缀）-> 实际 Cargo 二进制名
service_binary_name() {
    case "$1" in
        message-orchestrator) printf '%s' "flare-orchestrator" ;;
        *) printf '%s' "flare-$1" ;;
    esac
}

# 释放监听端口（避免上次异常退出后残留进程导致 gRPC transport error / AddrInUse）
free_listen_port() {
    local port="$1"
    if ! command -v lsof >/dev/null 2>&1; then
        return 0
    fi
    local pids
    pids=$(lsof -ti "tcp:${port}" -sTCP:LISTEN 2>/dev/null || true)
    if [ -z "$pids" ]; then
        return 0
    fi
    # 只停本栈的残留；别的栈或程序占着端口就留给它，启动会报端口占用。
    local owned pid mine=""
    owned=" $(pgrep -f "$(stack_process_pattern "$CARGO_TARGET_ROOT" 'flare-[a-z-]+' "$CONFIG_DIR")" | tr '\n' ' ') "
    for pid in $pids; do
        case "$owned" in
            *" $pid "*) mine="$mine $pid" ;;
            *) echo -e "${YELLOW}   端口 ${port} 被非本栈进程占用（PID ${pid}，$(ps -p "$pid" -o comm= 2>/dev/null)），不停止${NC}" ;;
        esac
    done
    [ -n "$mine" ] || return 0
    echo -e "${YELLOW}   释放端口 ${port}（本栈残留 PID:${mine}）...${NC}"
    # shellcheck disable=SC2086
    kill $mine 2>/dev/null || true
    sleep 1
    # shellcheck disable=SC2086
    kill -9 $mine 2>/dev/null || true
}

# Keep one launch path: launchctl does not inherit this shell's environment.
# Old launchctl jobs are still cleaned above, but new services use nohup.
source "$SCRIPT_DIR/lib/dev_process.sh"
# shellcheck source=lib/capability_build.sh
source "$SCRIPT_DIR/lib/capability_build.sh"

load_local_application_token_material() {
    local root="$LOGS_DIR/.dev-application-tokens"
    local exchange_file="$root/exchange"
    (umask 077
        mkdir -p "$root"
        for key in subscriber authority; do
            [ -s "$root/$key.pem" ] || openssl genpkey -algorithm Ed25519 -out "$root/$key.pem"
        done
        [ -s "$exchange_file" ] || openssl rand -hex 32 > "$exchange_file"
    )
    CORE_TOKEN_SUBSCRIBER_KEY="$(openssl base64 -A -in "$root/subscriber.pem")"
    CORE_TOKEN_SUBSCRIBER_PUBLIC="$(openssl pkey -in "$root/subscriber.pem" -pubout | openssl base64 -A)"
    CORE_TOKEN_AUTHORITY_KEY="$(openssl base64 -A -in "$root/authority.pem")"
    CORE_TOKEN_EXCHANGE_CREDENTIALS="${FLARE_CORE_APPLICATION_TOKEN_EXCHANGE_CREDENTIALS:-0:$(cat "$exchange_file")}"
    unset FLARE_CORE_APPLICATION_TOKEN_EXCHANGE_CREDENTIALS
    export -n CORE_TOKEN_SUBSCRIBER_KEY CORE_TOKEN_SUBSCRIBER_PUBLIC CORE_TOKEN_AUTHORITY_KEY CORE_TOKEN_EXCHANGE_CREDENTIALS

    CORE_CAPABILITY_ISSUERS="$(python3 - "$CORE_CAPABILITY_ISSUERS" <<'PYTHON'
import json
import sys

existing = sys.argv[1].strip()
if existing and not (existing.startswith("[") and existing.endswith("]")):
    raise SystemExit("Capability control issuer override must be a TOML array")
operations = ["/flare.control.v1.ApplicationTokenMaterialService/" + rpc for rpc in ("Snapshot", "Watch")]
grants = []
for subject in ("flare-api-gateway", "flare-signaling-gateway"):
    grants.append(
        '{subject=' + json.dumps(subject)
        + ',audience="flare-core-application-token-material",operations=' + json.dumps(operations)
        + ',apps=["*"],deployment_scope=true}'
    )
subscriber = (
    '{issuer="flare-core-token-reader",public_key="env:FLARE_CORE_TOKEN_SUBSCRIBER_PUBLIC_KEY",grants=['
    + ",".join(grants) + "]}"
)
prior = existing[1:-1].strip().rstrip(",")
print("[" + ",".join(filter(None, (prior, subscriber))) + "]")
PYTHON
)"
    CORE_TOKEN_AUTHORITY_ENV=(
        "FLARE_CORE_TOKEN_SUBSCRIBER_PUBLIC_KEY=$CORE_TOKEN_SUBSCRIBER_PUBLIC"
        "FLARE_CORE_APPLICATION_TOKEN_SIGNING_KEY=$CORE_TOKEN_AUTHORITY_KEY"
        "FLARE_CORE_APPLICATION_TOKEN_EXCHANGE_CREDENTIALS=$CORE_TOKEN_EXCHANGE_CREDENTIALS"
        "FLARE_CORE__SERVICES__CAPABILITY__APPLICATION_TOKENS__SIGNING_KEY=env:FLARE_CORE_APPLICATION_TOKEN_SIGNING_KEY"
        "FLARE_CORE__SERVICES__CAPABILITY__APPLICATION_TOKENS__EXCHANGE_CREDENTIALS=env:FLARE_CORE_APPLICATION_TOKEN_EXCHANGE_CREDENTIALS"
        "FLARE_CORE__SERVICES__CAPABILITY__APPLICATION_TOKENS__KEY_GENERATION=1"
    )
}

# Keep the cell identity key outside the inherited process environment. Only
# the two authenticated Core ingress processes may sign; Route/Ingest and
# Capability receive the public key. The IM Server's local launcher may supply an
# existing key directory so both products use the same Cell identity.
load_internal_context_keys() {
    local key_dir="${FLARE_INTERNAL_CTX_KEY_DIR:-$LOGS_DIR/.dev-internal-context}"
    local private_file="$key_dir/private.pem"
    local public_file="$key_dir/public.pem"
    local supplied_public="${FLARE_CORE_INTERNAL_CTX_PUBLIC_KEY:-}"
    local use_key_dir=0
    CORE_INTERNAL_PRIVATE_KEY="${FLARE_CORE_INTERNAL_CTX_PRIVATE_KEY:-}"
    CORE_INTERNAL_PUBLIC_KEY="$supplied_public"

    if [ -n "${FLARE_INTERNAL_CTX_KEY_DIR:-}" ]; then
        use_key_dir=1
        if [ -n "$CORE_INTERNAL_PRIVATE_KEY" ]; then
            echo "内部上下文私钥不能同时通过环境变量和密钥目录指定" >&2
            return 1
        fi
    elif [ -z "$CORE_INTERNAL_PRIVATE_KEY" ] && [ -z "$CORE_INTERNAL_PUBLIC_KEY" ]; then
        use_key_dir=1
        mkdir -p "$key_dir"
        chmod 700 "$key_dir"
        if [ ! -e "$private_file" ] && [ ! -e "$public_file" ]; then
            (umask 077; openssl genpkey -algorithm Ed25519 -out "$private_file" >/dev/null 2>&1 &&
                openssl pkey -in "$private_file" -pubout -out "$public_file" >/dev/null 2>&1) || {
                echo "无法生成本地内部上下文密钥" >&2
                return 1
            }
        fi
    fi

    if [ "$use_key_dir" -eq 1 ]; then
        if [ -L "$key_dir" ] || [ ! -d "$key_dir" ] ||
           [ -L "$private_file" ] || [ ! -f "$private_file" ] ||
           [ -L "$public_file" ] || [ ! -f "$public_file" ]; then
            echo "内部上下文密钥目录无效或密钥文件不完整" >&2
            return 1
        fi
        if ! openssl pkey -in "$private_file" -pubout 2>/dev/null | cmp -s - "$public_file"; then
            echo "内部上下文公私钥不匹配" >&2
            return 1
        fi
        local file_public
        file_public="$(openssl base64 -A -in "$public_file")"
        if [ -n "$CORE_INTERNAL_PUBLIC_KEY" ] &&
           [ "$CORE_INTERNAL_PUBLIC_KEY" != "$file_public" ] &&
           [ "$CORE_INTERNAL_PUBLIC_KEY" != "$(cat "$public_file")" ]; then
            echo "指定的内部上下文公钥与密钥目录不匹配" >&2
            return 1
        fi
        CORE_INTERNAL_PRIVATE_KEY="$(openssl base64 -A -in "$private_file")"
        CORE_INTERNAL_PUBLIC_KEY="$file_public"
    fi
    if [ -z "$CORE_INTERNAL_PRIVATE_KEY" ] || [ -z "$CORE_INTERNAL_PUBLIC_KEY" ]; then
        echo "内部上下文签名私钥或公钥缺失" >&2
        return 1
    fi
    # start_detached_process inherits this shell's exported environment. Never
    # leave credential variables exported globally and assume env_args filters.
    unset FLARE_CORE_INTERNAL_CTX_PRIVATE_KEY FLARE_CORE_INTERNAL_CTX_SIGNING_KEY
    unset FLARE_CORE_INTERNAL_CTX_PUBLIC_KEY FLARE_INTERNAL_CTX_KEY_DIR
    export -n CORE_INTERNAL_PRIVATE_KEY CORE_INTERNAL_PUBLIC_KEY
}

# Each control-ticket recipient gets its own registry. References to issuers
# can use files or the deployment's public-key environment variable.
load_control_issuer_registries() {
    CORE_CAPABILITY_ISSUERS="${FLARE_CORE__SERVICES__CAPABILITY__CONTROL_ISSUERS:-}"
    CORE_ONLINE_ISSUERS="${FLARE_CORE__SERVICES__SIGNALING_ONLINE__CONTROL_ISSUERS:-}"
    CORE_CONTROL_ISSUER_PUBLIC_KEY="${FLARE_CORE_CONTROL_ISSUER_PUBLIC_KEY:-}"
    CORE_ADMIN_GATEWAY_ENABLED="${FLARE_CORE_ADMIN_GATEWAY_ENABLED:-}"
    CORE_ADMIN_RPC_PRIVATE_KEY="${FLARE_CORE_ADMIN_RPC_PRIVATE_KEY:-}"
    CORE_ADMIN_RPC_SIGNING_KEY="${FLARE_CORE__SERVICES__ADMIN_GATEWAY__RPC_SIGNING_KEY:-}"
    CORE_ADMIN_HTTP_ISSUER_PUBLIC_KEY="${FLARE_CORE_ADMIN_HTTP_ISSUER_PUBLIC_KEY:-}"
    CORE_ADMIN_HTTP_ISSUERS="${FLARE_CORE__SERVICES__ADMIN_GATEWAY__ISSUERS:-}"
    unset FLARE_CORE_ADMIN_RPC_PRIVATE_KEY FLARE_CORE_ADMIN_HTTP_ISSUER_PUBLIC_KEY
    unset FLARE_CORE__SERVICES__ADMIN_GATEWAY__ISSUERS FLARE_CORE__SERVICES__ADMIN_GATEWAY__RPC_SIGNING_KEY
    export -n CORE_ADMIN_RPC_PRIVATE_KEY CORE_ADMIN_RPC_SIGNING_KEY CORE_ADMIN_HTTP_ISSUER_PUBLIC_KEY CORE_ADMIN_HTTP_ISSUERS
    unset FLARE_CORE__SERVICES__CAPABILITY__CONTROL_ISSUERS FLARE_CORE__SERVICES__SIGNALING_ONLINE__CONTROL_ISSUERS
    unset FLARE_CORE_CONTROL_ISSUER_PUBLIC_KEY FLARE_CORE_ADMIN_GATEWAY_ENABLED FLARE_CORE_ADMIN_GATEWAY_TOKEN_SECRET
    export -n CORE_CAPABILITY_ISSUERS CORE_ONLINE_ISSUERS CORE_CONTROL_ISSUER_PUBLIC_KEY CORE_ADMIN_GATEWAY_ENABLED
}

# Message Ingest stamps a write proof on the messages that need one and Storage Writer
# refuses to start without the key that verifies it (release/supervise-core.toml gives the
# pair to Ingest and the public half to the Writer). Both read Base64 PKCS8 / SPKI DER.
# Supply both, or let this launcher keep a local Ed25519 pair under logs/.dev-write-proof.
load_write_proof_keys() {
    CORE_WRITE_PROOF_PRIVATE_KEY="${FLARE_CORE_WRITE_PROOF_PRIVATE_KEY:-}"
    CORE_WRITE_PROOF_PUBLIC_KEY="${FLARE_CORE_WRITE_PROOF_PUBLIC_KEY:-}"
    unset FLARE_CORE_WRITE_PROOF_PRIVATE_KEY FLARE_CORE_WRITE_PROOF_PUBLIC_KEY
    if [ -n "$CORE_WRITE_PROOF_PRIVATE_KEY" ] || [ -n "$CORE_WRITE_PROOF_PUBLIC_KEY" ]; then
        if [ -z "$CORE_WRITE_PROOF_PRIVATE_KEY" ] || [ -z "$CORE_WRITE_PROOF_PUBLIC_KEY" ]; then
            echo "写入证明的私钥与公钥要同时提供" >&2
            return 1
        fi
    else
        local key_dir="$LOGS_DIR/.dev-write-proof"
        local private_file="$key_dir/private.pem"
        mkdir -p "$key_dir"
        chmod 700 "$key_dir"
        if [ -L "$private_file" ]; then
            echo "写入证明密钥文件无效" >&2
            return 1
        fi
        if [ ! -e "$private_file" ]; then
            (umask 077; openssl genpkey -algorithm Ed25519 -out "$private_file" >/dev/null 2>&1) || {
                echo "无法生成本地写入证明密钥" >&2
                return 1
            }
        fi
        CORE_WRITE_PROOF_PRIVATE_KEY="$(openssl pkcs8 -topk8 -nocrypt -in "$private_file" -outform DER 2>/dev/null | openssl base64 -A)"
        CORE_WRITE_PROOF_PUBLIC_KEY="$(openssl pkey -in "$private_file" -pubout -outform DER 2>/dev/null | openssl base64 -A)"
    fi
    # Refuse here, with a message, what Message Ingest and Storage Writer would refuse at
    # startup.
    local private_description public_description derived_public canonical_private canonical_public
    private_description="$(printf '%s' "$CORE_WRITE_PROOF_PRIVATE_KEY" | openssl base64 -d -A | openssl pkey -inform DER -text -noout 2>/dev/null)" || return 1
    public_description="$(printf '%s' "$CORE_WRITE_PROOF_PUBLIC_KEY" | openssl base64 -d -A | openssl pkey -pubin -inform DER -text -noout 2>/dev/null)" || return 1
    canonical_private="$(printf '%s' "$CORE_WRITE_PROOF_PRIVATE_KEY" | openssl base64 -d -A | openssl pkcs8 -inform DER -topk8 -nocrypt -outform DER 2>/dev/null | openssl base64 -A)"
    canonical_public="$(printf '%s' "$CORE_WRITE_PROOF_PUBLIC_KEY" | openssl base64 -d -A | openssl pkey -pubin -inform DER -pubout -outform DER 2>/dev/null | openssl base64 -A)"
    derived_public="$(printf '%s' "$CORE_WRITE_PROOF_PRIVATE_KEY" | openssl base64 -d -A | openssl pkey -inform DER -pubout -outform DER 2>/dev/null | openssl base64 -A)"
    if [[ "$private_description" != *ED25519* ]] || [[ "$public_description" != *ED25519* ]] ||
       [ "$canonical_private" != "$CORE_WRITE_PROOF_PRIVATE_KEY" ] ||
       [ "$canonical_public" != "$CORE_WRITE_PROOF_PUBLIC_KEY" ] ||
       [ "$derived_public" != "$CORE_WRITE_PROOF_PUBLIC_KEY" ]; then
        echo "写入证明密钥必须是配对的 Ed25519 Base64 PKCS8 / SPKI DER" >&2
        return 1
    fi
    export -n CORE_WRITE_PROOF_PRIVATE_KEY CORE_WRITE_PROOF_PUBLIC_KEY
}

# Push Server and Push Worker refuse to start until the deployment states how broker
# records are protected (flare_im_core_service_kit::push_delivery), and broker-isolated needs a
# NATS URL with credentials. Like release/supervise-core.toml, start them only when
# FLARE_CORE_PUSH_SERVER_DELIVERY_READY / FLARE_CORE_PUSH_WORKER_DELIVERY_READY say the deployment is ready;
# otherwise the launcher would stop at a paused consumer.
push_service_enabled() {
    case "$1" in
        push-server) [ -n "${FLARE_CORE_PUSH_SERVER_DELIVERY_READY:-}" ] ;;
        push-worker) [ -n "${FLARE_CORE_PUSH_WORKER_DELIVERY_READY:-}" ] ;;
        *) return 0 ;;
    esac
}

# Capability's own context key (kid=capability) and its plugin keys: only Capability reads
# them, and release/supervise-core.toml gives them to capability alone. They leave the
# inherited environment here and go to the capability process only, together with the
# reference that turns each one on (services.capability.plugin.<field> = "env:<NAME>"), so no
# other Core process holds the key that posts plugin cards and publishes plugin shared state.
# Plugin endpoints are not secrets: set them as FLARE_CORE__SERVICES__CAPABILITY__PLUGIN__<FIELD>.
CAPABILITY_ONLY_ENV=(
    FLARE_CORE_CAPABILITY_CTX_PRIVATE_KEY
    FLARE_CORE_PLUGIN_CALL_SIGNING_KEY
    FLARE_CORE_PLUGIN_CALL_PUBLIC_KEYS
    FLARE_CORE_PLUGIN_PUBLISHER_KEYS
    FLARE_CORE_PLUGIN_CONFIG_KEY
)
capability_secret_field() {
    case "$1" in
        FLARE_CORE_CAPABILITY_CTX_PRIVATE_KEY) printf 'CTX_PRIVATE_KEY' ;;
        *) printf '%s' "${1#FLARE_CORE_PLUGIN_}" ;;
    esac
}
load_capability_env() {
    CORE_CAPABILITY_ENV=()
    # The plugin resource bridge, the card route read and realtime wake-ups sign as this Cell:
    # Capability then needs the Cell private key as well.
    CORE_CAPABILITY_SIGNS_READS=""
    [ -n "${FLARE_CORE__SERVICES__CAPABILITY__PLUGIN__RESOURCE_CONVERSATION_URL:-}${FLARE_CORE__SERVICES__CAPABILITY__PLUGIN__CARD_INGEST_URL:-}${FLARE_CORE__SERVICES__CAPABILITY__PLUGIN__REALTIME_PUSH_URL:-}" ] &&
        CORE_CAPABILITY_SIGNS_READS=1
    local name value
    for name in "${CAPABILITY_ONLY_ENV[@]}"; do
        if value="$(printenv "$name")" && [ -n "$value" ]; then
            CORE_CAPABILITY_ENV+=("$name=$value")
            CORE_CAPABILITY_ENV+=("FLARE_CORE__SERVICES__CAPABILITY__PLUGIN__$(capability_secret_field "$name")=env:$name")
        fi
        unset "$name"
    done
}

# Config tree (flare_im_server_runtime::config): every process gets --config "$CONFIG_DIR".
# Secrets are env: references in config/; logs/dev.env (git-ignored, 0600) holds every value the
# local stack needs, so `set -a; . logs/dev.env; set +a; <bin> --config config --check-config`
# reproduces a process's startup check. The infrastructure part is exported to every process;
# signing keys stay scoped per process below (env_args), exactly as before.
CONFIG_DIR="$PROJECT_ROOT/config"
DEV_ENV_FILE="$LOGS_DIR/dev.env"
DETACHED_ARGS=(--config "$CONFIG_DIR")
write_dev_env() {
    local redis="${FLARE_DEV_REDIS_URL:-redis://localhost:26379}"
    local nats="${FLARE_CORE_NATS_URL:-nats://127.0.0.1:24222}"
    # Usage reporting is opt-in: only a caller-supplied URL turns it on for the counting services.
    CORE_USAGE_REQUESTED="${FLARE_CORE_USAGE_NATS_URL:+1}"
    # Redis DB numbers are the ones the profiles used before the typed config (base.toml resources).
    CORE_SHARED_ENV=(
        "FLARE_CORE_POSTGRES_URL=${FLARE_CORE_POSTGRES_URL:-postgres://flare:flare123@localhost:25432/flare2}"
        "FLARE_CORE_CONVERSATION_STORE_REDIS_URL=${FLARE_CORE_CONVERSATION_STORE_REDIS_URL:-$redis/0}"
        "FLARE_CORE_TOKEN_STORE_REDIS_URL=${FLARE_CORE_TOKEN_STORE_REDIS_URL:-$redis/1}"
        "FLARE_CORE_MEDIA_METADATA_REDIS_URL=${FLARE_CORE_MEDIA_METADATA_REDIS_URL:-$redis/2}"
        "FLARE_CORE_UPLOAD_CONVERSATIONS_REDIS_URL=${FLARE_CORE_UPLOAD_CONVERSATIONS_REDIS_URL:-$redis/3}"
        "FLARE_CORE_MESSAGE_WAL_REDIS_URL=${FLARE_CORE_MESSAGE_WAL_REDIS_URL:-$redis/4}"
        "FLARE_CORE_PUSH_REDIS_URL=${FLARE_CORE_PUSH_REDIS_URL:-$redis/5}"
        # Online sessions always lived in the conversation_store DB; gateway, Online and Push share it.
        "FLARE_CORE_SIGNALING_SESSION_REDIS_URL=${FLARE_CORE_SIGNALING_SESSION_REDIS_URL:-$redis/0}"
        # Route's session QPS counters (read only with services.signaling_route.flow_control_enabled).
        "FLARE_CORE_ROUTER_REDIS_URL=${FLARE_CORE_ROUTER_REDIS_URL:-$redis/0}"
        "FLARE_CORE_NATS_URL=$nats"
        # Storage Reader / Writer reference the audit and usage NATS in their files.
        "FLARE_CORE_AUDIT_NATS_URL=${FLARE_CORE_AUDIT_NATS_URL:-$nats}"
        "FLARE_CORE_USAGE_NATS_URL=${FLARE_CORE_USAGE_NATS_URL:-$nats}"
        "FLARE_CORE_S3_ACCESS_KEY=${FLARE_CORE_S3_ACCESS_KEY:-rustfsadmin}"
        "FLARE_CORE_S3_SECRET_KEY=${FLARE_CORE_S3_SECRET_KEY:-rustfsadmin}"
    )
    local scoped=(
        "FLARE_CORE_TOKEN_SUBSCRIBER_SIGNING_KEY=$CORE_TOKEN_SUBSCRIBER_KEY"
        "${CORE_TOKEN_AUTHORITY_ENV[@]}"
        "FLARE_CORE_INTERNAL_CTX_PRIVATE_KEY=$CORE_INTERNAL_PRIVATE_KEY"
        "FLARE_CORE_INTERNAL_CTX_PUBLIC_KEY=$CORE_INTERNAL_PUBLIC_KEY"
        "FLARE_CORE_WRITE_PROOF_PRIVATE_KEY=$CORE_WRITE_PROOF_PRIVATE_KEY"
        "FLARE_CORE_WRITE_PROOF_PUBLIC_KEY=$CORE_WRITE_PROOF_PUBLIC_KEY"
    )
    [ -z "$CORE_CONTROL_ISSUER_PUBLIC_KEY" ] || scoped+=("FLARE_CORE_CONTROL_ISSUER_PUBLIC_KEY=$CORE_CONTROL_ISSUER_PUBLIC_KEY")
    [ -z "$CORE_CAPABILITY_ISSUERS" ] || scoped+=("FLARE_CORE__SERVICES__CAPABILITY__CONTROL_ISSUERS=$CORE_CAPABILITY_ISSUERS")
    [ -z "$CORE_ONLINE_ISSUERS" ] || scoped+=("FLARE_CORE__SERVICES__SIGNALING_ONLINE__CONTROL_ISSUERS=$CORE_ONLINE_ISSUERS")
    local entry
    (
        umask 077
        {
            echo "# Generated by scripts/start_server.sh; do not commit. Secrets of the local Core stack."
            for entry in "${CORE_SHARED_ENV[@]}" "${scoped[@]}" ${CORE_CAPABILITY_ENV[@]+"${CORE_CAPABILITY_ENV[@]}"}; do
                printf '%s=%q\n' "${entry%%=*}" "${entry#*=}"
            done
        } > "$DEV_ENV_FILE.tmp"
        mv "$DEV_ENV_FILE.tmp" "$DEV_ENV_FILE"
    )
    unset FLARE_DEV_REDIS_URL
    export "${CORE_SHARED_ENV[@]}"
}

FLARE_BUILD_PROFILE="${FLARE_BUILD_PROFILE:-debug}"
case "$FLARE_BUILD_PROFILE" in
    debug|release)
        ;;
    *)
        echo -e "${RED}错误: FLARE_BUILD_PROFILE 只能是 debug 或 release，当前: $FLARE_BUILD_PROFILE${NC}"
        exit 1
        ;;
esac

# 解析 Cargo 实际产物目录：上层仓库 `.cargo/config.toml` 可能将 `target-dir` 指到仓库根的 `target/`，
# 与 `flare-im-core-server/target` 不一致；启动与停止脚本必须使用与 `cargo build` 相同的 profile 目录。
resolve_cargo_target_profile() {
    local profile="$1"
    if [ -n "${CARGO_TARGET_DIR:-}" ]; then
        printf '%s/%s\n' "${CARGO_TARGET_DIR%/}" "$profile"
        return 0
    fi
    local meta td
    td=""
    meta=$(cd "$PROJECT_ROOT" && cargo metadata --format-version=1 --no-deps 2>/dev/null) || true
    if [ -n "$meta" ]; then
        if command -v jq >/dev/null 2>&1; then
            td=$(printf '%s' "$meta" | jq -r '.target_directory // empty' 2>/dev/null) || true
        fi
        if [ -z "$td" ] || [ "$td" = "null" ]; then
            td=$(printf '%s' "$meta" | grep -o '"target_directory":"[^"]*"' | head -1 | sed 's/"target_directory":"//;s/"$//')
        fi
        if [ -n "$td" ]; then
            printf '%s/%s\n' "$td" "$profile"
            return 0
        fi
    fi
    printf '%s/target/%s\n' "$PROJECT_ROOT" "$profile"
}
CARGO_TARGET_BIN_DIR="$(resolve_cargo_target_profile "$FLARE_BUILD_PROFILE")"
CARGO_TARGET_ROOT="${CARGO_TARGET_BIN_DIR%/*}"
CARGO_BUILD_ARGS=(build --all)
if [ "$FLARE_BUILD_PROFILE" = "release" ]; then
    CARGO_BUILD_ARGS+=(--release)
fi

# 启动脚本依赖的核心二进制（与 CORE_SERVICES + access-gateway 一致）
REQUIRED_CORE_BINARIES=(
    flare-signaling-online
    flare-signaling-route
    flare-capability
    flare-conversation
    flare-message-ingest
    flare-orchestrator
    flare-storage-writer
    flare-storage-reader
    flare-sync-orchestrator
    flare-push-proxy
    flare-push-server
    flare-push-worker
    flare-media
    flare-api-gateway
    flare-signaling-gateway
)
if [ -n "$CORE_ADMIN_GATEWAY_ENABLED" ]; then
    REQUIRED_CORE_BINARIES+=(flare-admin-gateway)
fi

core_binaries_ready() {
    local bin
    for bin in "${REQUIRED_CORE_BINARIES[@]}"; do
        if [ ! -x "$CARGO_TARGET_BIN_DIR/$bin" ]; then
            return 1
        fi
    done
    return 0
}

echo -e "${YELLOW}📋 准备有界日志目录...${NC}"
# 日志由 rotating_service.py 管理；不要 unlink 运行中服务仍持有的文件。
mkdir -p "$LOGS_DIR"
echo -e "${GREEN}   ✓ 日志目录已准备${NC}"
echo ""

# 解析参数
GATEWAY_MODE="${1:-single}"  # 默认单网关模式
VERBOSE_LOG_MODE=""           # 第二参数 trace|debug 时启用全量 RUST_LOG=trace（仅排障）

# 与 flare-im-server-runtime `default_env_filter` 同类项对齐：默认业务 info，ORM/MQ/gRPC 栈降噪。
# 勿默认 trace：会覆盖 TOML 降噪并让 sqlx 等把 logs/ 撑到数 GB。
IM_CORE_DEFAULT_RUST_LOG='info,hyper=warn,reqwest=warn,h2=warn,rdkafka=warn,tower=warn,tokio=warn,sqlx=warn,tantivy=warn,async_nats=warn,tonic=warn,redis=warn'

if [ "$GATEWAY_MODE" != "single" ] && [ "$GATEWAY_MODE" != "multi" ]; then
    echo -e "${RED}错误: 无效的参数 '$GATEWAY_MODE'${NC}"
    echo "使用方法: $0 [single|multi] [trace|debug]"
    echo "  - single: 启动单网关模式（默认）"
    echo "  - multi:  启动多网关模式"
    echo "  - trace|debug: 第二参数，全量跟踪（RUST_LOG=trace；debug 为历史别名）"
    echo "  - 默认: 未设置环境变量 RUST_LOG 时使用业务 info + 第三方降噪"
    exit 1
fi

if [ "${2:-}" = "trace" ] || [ "${2:-}" = "debug" ]; then
    VERBOSE_LOG_MODE=1
    export RUST_LOG="${RUST_LOG:-trace}"
    echo -e "${GREEN}🔧 全量跟踪日志: RUST_LOG=$RUST_LOG（logs 体积会显著增大）${NC}"
    echo ""
else
    export RUST_LOG="${RUST_LOG:-$IM_CORE_DEFAULT_RUST_LOG}"
fi

# 缺省沿用 base.toml 的 consul（IM 开发栈按 Consul 发现 Core）。不起 Consul 的单机调试可设
# FLARE_CORE__REGISTRY__MODE=static，服务间改按 config/base.toml 的 [registry.static.core] 地址簿互连。

# 创建日志目录
mkdir -p "$LOGS_DIR"
load_internal_context_keys
load_control_issuer_registries
load_local_application_token_material
load_write_proof_keys
load_capability_env
write_dev_env
echo -e "${BLUE}🔐 本地密钥与连接串: logs/dev.env（0600，不提交）${NC}"
echo ""

echo -e "${BLUE}========================================${NC}"
echo -e "${BLUE}  Flare IM Core 完整服务启动脚本${NC}"
echo -e "${BLUE}========================================${NC}"
echo -e "${YELLOW}📁 日志目录: $LOGS_DIR${NC}"
echo -e "${YELLOW}🚪 网关模式: $GATEWAY_MODE${NC}"
echo -e "${YELLOW}📦 构建模式: $FLARE_BUILD_PROFILE${NC}"
if [ -n "$VERBOSE_LOG_MODE" ]; then
    echo -e "${GREEN}🔧 日志: RUST_LOG=$RUST_LOG${NC}"
else
    echo -e "${BLUE}   日志: RUST_LOG=$RUST_LOG${NC}"
fi
echo ""

# 检查基础设施服务
echo -e "${YELLOW}📦 检查基础设施服务状态...${NC}"
MISSING_INFRA=0
check_service() {
    local service=$1
    local port=$2
    
    if nc -z localhost $port 2>/dev/null; then
        echo -e "${GREEN}   ✓ $service 已就绪 (端口 $port)${NC}"
        return 0
    else
        echo -e "${RED}   ✗ $service 未运行 (端口 $port)${NC}"
        return 1
    fi
}

check_required_service() {
    check_service "$1" "$2" || MISSING_INFRA=1
}

resolve_mq_backend() {
    if [ -n "${FLARE_CORE__PRODUCT__MQ__DEFAULT_BACKEND:-}" ]; then
        printf '%s\n' "$(printf '%s' "$FLARE_CORE__PRODUCT__MQ__DEFAULT_BACKEND" | tr -d '"' | tr '[:upper:]' '[:lower:]')"
        return 0
    fi

    awk '
        /^\[product\.mq\]/ { in_mq=1; next }
        /^\[/ && in_mq { exit }
        in_mq && $1 == "default_backend" {
            gsub(/"/, "", $3);
            print tolower($3);
            exit
        }
    ' "$PROJECT_ROOT/config/base.toml"
}

MQ_BACKEND="$(resolve_mq_backend)"
[ -n "$MQ_BACKEND" ] || MQ_BACKEND="nats"

check_required_service "Redis" "26379"
check_required_service "PostgreSQL" "25432"
check_required_service "RustFS/S3" "29000"
case "$MQ_BACKEND" in
    kafka)
        echo -e "${YELLOW}   ↷ Kafka 端口检查已跳过（由服务启动时按配置连接）${NC}"
        ;;
    nats|jetstream)
        check_required_service "NATS JetStream" "24222"
        ;;
    *)
        echo -e "${RED}   ✗ 未支持的 MQ 后端: $MQ_BACKEND (期望 nats|jetstream|kafka)${NC}"
        MISSING_INFRA=1
        ;;
esac
if [ "${FLARE_CORE__REGISTRY__MODE:-}" = "static" ]; then
    echo -e "${YELLOW}   ↷ Consul 检查已跳过（FLARE_CORE__REGISTRY__MODE=static）${NC}"
else
    check_required_service "Consul" "28500"
fi

echo ""
echo -e "${YELLOW}💡 提示: 如需启动基础设施服务，请运行:${NC}"
echo "   ${BLUE}cd deploy && docker compose -f docker-compose.yml -f docker-compose.nats.yml up -d consul redis postgres nats rustfs${NC}"
echo ""

if [ "$MISSING_INFRA" -ne 0 ]; then
    echo -e "${RED}❌ 基础设施未全部就绪，已停止启动，避免客户端连接到半活服务。${NC}"
    exit 1
fi

case "$MQ_BACKEND" in
    kafka)
        echo -e "${YELLOW}📬 当前 MQ: Kafka (bootstrap: 127.0.0.1:29092)，NATS 不参与业务链路${NC}"
        ;;
    nats|jetstream)
        echo -e "${YELLOW}📬 当前 MQ: NATS JetStream，Stream 将由服务启动时按配置自动创建/更新${NC}"
        ;;
esac
echo ""

# 检查并停止旧进程
echo -e "${YELLOW}🔍 检查并停止旧进程...${NC}"

# 定义所有核心服务（包含 Makefile 中所有 run-* 服务）
# 注意：access-gateway (Signaling Gateway 服务，位于 flare-signaling/gateway) 不在核心服务列表中，将通过单/多网关模式启动
CORE_SERVICES=(
    "capability"
    "signaling-online"
    "signaling-route"
    "conversation"
    "message-ingest"
    "message-orchestrator"
    "storage-writer"
    "storage-reader"
    "sync-orchestrator"
    "push-proxy"
    "push-server"
    "push-worker"
    "media"
    "api-gateway"
)
# Always stop a previously launched Admin Gateway, including when the switch was
# removed. Only start it when FLARE_CORE_ADMIN_GATEWAY_ENABLED is set; the regular
# Core-only profile keeps the admin surface closed.
CORE_STOP_SERVICES=("${CORE_SERVICES[@]}" "admin-gateway")
if [ -n "$CORE_ADMIN_GATEWAY_ENABLED" ]; then
    CORE_SERVICES+=("admin-gateway")
fi
ENABLED_CORE_SERVICES=()
for service in "${CORE_SERVICES[@]}"; do
    if push_service_enabled "$service"; then
        ENABLED_CORE_SERVICES+=("$service")
    else
        echo -e "${YELLOW}   跳过 $service：未设置 $(echo "$service" | tr 'a-z-' 'A-Z_')_DELIVERY_READY（Push 消费者在声明 broker 来源保护前不启动）${NC}"
    fi
done
CORE_SERVICES=("${ENABLED_CORE_SERVICES[@]}")

# 停止所有核心服务
for service in "${CORE_STOP_SERVICES[@]}"; do
    pid_file="$LOGS_DIR/flare-$service.pid"
    if [ -f "$pid_file" ]; then
        pid=$(cat "$pid_file")
        if ps -p "$pid" > /dev/null 2>&1; then
            echo -e "${YELLOW}   停止旧的 $service 进程 (PID: $pid)...${NC}"
            kill "$pid" 2>/dev/null || true
            sleep 1
            if ps -p "$pid" > /dev/null 2>&1; then
                kill -9 "$pid" 2>/dev/null || true
            fi
            rm -f "$pid_file"
        else
            rm -f "$pid_file"
        fi
    fi
    # 额外检查：按实际二进制名停止本栈残留（message-orchestrator -> flare-orchestrator）。只认本栈
    # target 产物且 --config 是本栈的 config/：共用 target/ 的其它栈（worktree、~/.flare-livesmoke）不受影响。
    stop_stack_processes "$CARGO_TARGET_ROOT" "$(service_binary_name "$service")" "$CONFIG_DIR" || true
done

# 清理已知本地服务监听端口，避免 release/debug 切换或异常退出留下旧进程。
# 仅覆盖本启动脚本管理的 core/access gateway 端口，不触碰中间件端口。
STARTUP_LISTEN_PORTS=(
    50050 50061 50062 50090 50110 50181
    19181 19182
    60051 60052 60060 60070 60071 60080 60081 60083 60084
)
for port in "${STARTUP_LISTEN_PORTS[@]}"; do
    free_listen_port "$port"
done

# 停止默认的 access-gateway 实例（如果存在）
pid_file="$LOGS_DIR/flare-access-gateway.pid"
if [ -f "$pid_file" ]; then
    pid=$(cat "$pid_file")
    if ps -p "$pid" > /dev/null 2>&1; then
        echo -e "${YELLOW}   停止默认 access-gateway 进程 (PID: $pid)...${NC}"
        kill "$pid" 2>/dev/null || true
        sleep 1
        if ps -p "$pid" > /dev/null 2>&1; then
            kill -9 "$pid" 2>/dev/null || true
        fi
        rm -f "$pid_file"
    else
        rm -f "$pid_file"
    fi
fi

# 停止多网关实例（使用普通数组，兼容 bash 3.x）
# 格式: gateway_key:region:gateway_id:ws_port:grpc_port
# 端口分配规则：
#   - WebSocket: ws_port (客户端连接)
#   - QUIC: ws_port + 1 (客户端连接)
#   - gRPC: grpc_port (服务间调用，直接地址连接)
# 注意：端口间隔至少 10，避免冲突
GATEWAYS=(
    "beijing-1:beijing:gateway-beijing-1:60051:60060"
    "shanghai-1:shanghai:gateway-shanghai-1:60070:60080"
)

for gateway_config in "${GATEWAYS[@]}"; do
    IFS=':' read -r gateway_key region gateway_id ws_port grpc_port <<< "$gateway_config"
    pid_file="$LOGS_DIR/flare-access-gateway-$gateway_key.pid"
    if [ -f "$pid_file" ]; then
        pid=$(cat "$pid_file")
        if ps -p "$pid" > /dev/null 2>&1; then
            echo -e "${YELLOW}   停止多网关实例 $gateway_key (PID: $pid)...${NC}"
            kill "$pid" 2>/dev/null || true
            sleep 1
            if ps -p "$pid" > /dev/null 2>&1; then
                kill -9 "$pid" 2>/dev/null || true
            fi
            rm -f "$pid_file"
        else
            rm -f "$pid_file"
        fi
    fi
done

sleep 1
echo -e "${GREEN}   ✓ 旧进程清理完成${NC}"
echo ""

cd "$PROJECT_ROOT"

# 先统一编译所有服务（避免并发编译导致文件锁冲突）
echo -e "${YELLOW}📦 编译所有核心服务...${NC}"
# 自动检测并设置 PROTOC 环境变量
if [ -z "$PROTOC" ]; then
    if command -v protoc > /dev/null 2>&1; then
        export PROTOC=$(which protoc)
    elif [ -f "/opt/homebrew/bin/protoc" ]; then
        export PROTOC="/opt/homebrew/bin/protoc"
    elif [ -f "/usr/local/bin/protoc" ]; then
        export PROTOC="/usr/local/bin/protoc"
    fi
fi

if [ -n "$PROTOC" ] && [ -f "$PROTOC" ]; then
    echo -e "${GREEN}   📦 使用 protoc: $PROTOC${NC}"
else
    echo -e "${RED}   ✗ 错误: 未找到 protoc 编译器${NC}"
    echo -e "${YELLOW}   请安装 protobuf: brew install protobuf${NC}"
    echo -e "${YELLOW}   或设置 PROTOC 环境变量指向 protoc 路径${NC}"
    exit 1
fi

BUILD_LOG="$LOGS_DIR/cargo-build.log"
if [ "${FLARE_SKIP_BUILD:-0}" = "1" ] && core_binaries_ready; then
    echo -e "${GREEN}   ↷ 跳过编译 (FLARE_SKIP_BUILD=1，二进制已在 $CARGO_TARGET_BIN_DIR)${NC}"
elif [ "${FLARE_SKIP_BUILD:-0}" = "1" ]; then
    echo -e "${YELLOW}   ⚠ FLARE_SKIP_BUILD=1 但部分二进制缺失，仍将执行 cargo build${NC}"
fi

if [ "${FLARE_SKIP_BUILD:-0}" != "1" ] || ! core_binaries_ready; then
    cargo_build_cmd=(cargo "${CARGO_BUILD_ARGS[@]}")
    if [ -n "${CARGO_BUILD_JOBS:-}" ]; then
        cargo_build_cmd+=(--jobs "$CARGO_BUILD_JOBS")
        echo -e "${BLUE}   并行编译: --jobs $CARGO_BUILD_JOBS${NC}"
    fi
    echo -e "${BLUE}   编译日志: $BUILD_LOG${NC}"
    if ! PROTOC="$PROTOC" "${cargo_build_cmd[@]}" > "$BUILD_LOG" 2>&1; then
        echo -e "${RED}   ✗ 编译失败，末尾输出:${NC}"
        tail -n 40 "$BUILD_LOG" || true
        echo -e "${YELLOW}   完整日志: $BUILD_LOG${NC}"
        echo -e "${YELLOW}   或运行: PROTOC=$PROTOC ${cargo_build_cmd[*]}${NC}"
        exit 1
    fi
    # 有 flare-im-plugin-runtime 时，用链接插件服务路由的 flare-capability 覆盖开源版（同名同目录），
    # 见 scripts/lib/capability_build.sh。
    capability_build_args=()
    if [ "$FLARE_BUILD_PROFILE" = "release" ]; then
        capability_build_args+=(--release)
    fi
    if [ -n "${CARGO_BUILD_JOBS:-}" ]; then
        capability_build_args+=(--jobs "$CARGO_BUILD_JOBS")
    fi
    if ! PROTOC="$PROTOC" flare_build_capability_with_plugin_host "$PROJECT_ROOT" "$CARGO_TARGET_ROOT" \
        ${capability_build_args[@]+"${capability_build_args[@]}"} >> "$BUILD_LOG" 2>&1; then
        echo -e "${RED}   ✗ flare-capability（with-plugin-host）编译失败，末尾输出:${NC}"
        tail -n 40 "$BUILD_LOG" || true
        exit 1
    fi
    grep '^flare-capability: ' "$BUILD_LOG" | tail -n 1 | sed 's/^/   /' || true
fi
echo -e "${GREEN}   ✓ 编译完成${NC}"
echo ""

# 启动核心服务
echo -e "${GREEN}🚀 启动 Flare IM Core 核心服务...${NC}"

# 定义服务启动顺序（按照依赖关系排序）
# 1. 能力服务：capability（提供令牌材料订阅和控制面 gRPC）
# 2. 基础服务：signaling-online（在线状态服务）、signaling-route（路由目录服务）
# 3. 会话服务：conversation（会话管理服务）
# 4. 消息摄入：message-ingest（发送 gRPC、seq、WAL、Pre/PostSend Hook）
# 5. 消息编排：message-orchestrator（主消息流 fanout、消息操作事件）
# 6. 存储服务：storage-writer（消息持久化）、storage-reader（消息查询）
# 7. 同步编排：sync-orchestrator（统一 SyncService 入口）
# 8. 推送服务：push-server（推送服务）、push-worker（推送工作器）
# 9. 媒资服务：media（媒资服务）
# 10. API 网关：api-gateway（业务系统统一入口）
# 11. 管理网关：admin-gateway（仅在设置 FLARE_CORE_ADMIN_GATEWAY_ENABLED 时启动）
# 12. 接入网关：signaling-gateway (Signaling Gateway 服务，位于 flare-signaling/gateway，通过单/多网关模式启动，见下方启动部分)

wait_for_listen_port() {
    local port=$1
    local label=$2
    local max_wait=${3:-90}
    local waited=0
    while [ "$waited" -lt "$max_wait" ]; do
        if command -v nc >/dev/null 2>&1 && nc -z localhost "$port" 2>/dev/null; then
            return 0
        elif lsof -iTCP:"$port" -sTCP:LISTEN >/dev/null 2>&1; then
            return 0
        fi
        sleep 2
        waited=$((waited + 2))
    done
    echo -e "${YELLOW}   ⚠ $label 端口 $port 在 ${max_wait}s 内未就绪${NC}"
    return 1
}

# 启动服务（后台运行）
for service in "${CORE_SERVICES[@]}"; do
    echo -e "${YELLOW}   启动 $service...${NC}"
    
    # 根据服务名称构建包名和二进制名称
    case "$service" in
        "signaling-online")
            PACKAGE="flare-signaling-online"
            BIN_NAME="flare-signaling-online"
            ENV_VARS=""
            ;;
        "signaling-route")
            PACKAGE="flare-signaling-route"
            BIN_NAME="flare-signaling-route"
            ENV_VARS=""
            ;;
        "capability")
            PACKAGE="flare-capability"
            BIN_NAME="flare-capability"
            ENV_VARS=""
            ;;
        "conversation")
            PACKAGE="flare-conversation"
            BIN_NAME="flare-conversation"
            ENV_VARS=""
            ;;
        "message-ingest")
            PACKAGE="flare-message-ingest"
            BIN_NAME="flare-message-ingest"
            ENV_VARS=""
            ;;
        "message-orchestrator")
            PACKAGE="flare-orchestrator"
            BIN_NAME="flare-orchestrator"
            ENV_VARS=""
            ;;
        "storage-writer")
            PACKAGE="flare-storage-writer"
            BIN_NAME="flare-storage-writer"
            ENV_VARS=""
            ;;
        "storage-reader")
            PACKAGE="flare-storage-reader"
            BIN_NAME="flare-storage-reader"
            ENV_VARS=""
            ;;
        "sync-orchestrator")
            PACKAGE="flare-sync-orchestrator"
            BIN_NAME="flare-sync-orchestrator"
            ENV_VARS=""
            ;;
        "push-proxy")
            PACKAGE="flare-push-proxy"
            BIN_NAME="flare-push-proxy"
            ENV_VARS=""
            ;;
        "push-server")
            PACKAGE="flare-push-server"
            BIN_NAME="flare-push-server"
            ENV_VARS=""
            ;;
        "push-worker")
            PACKAGE="flare-push-worker"
            BIN_NAME="flare-push-worker"
            ENV_VARS=""
            ;;
        "media")
            PACKAGE="flare-media"
            BIN_NAME="flare-media"
            ENV_VARS=""
            ;;
        "api-gateway")
            PACKAGE="flare-api-gateway"
            BIN_NAME="flare-api-gateway"
            ENV_VARS=""
            ;;
        "admin-gateway")
            PACKAGE="flare-admin-gateway"
            BIN_NAME="flare-admin-gateway"
            ENV_VARS=""
            ;;
        *)
            echo -e "${RED}   ✗ 未知服务: $service${NC}"
            continue
            ;;
    esac
    
    # 设置 PID 文件路径
    pid_file="$LOGS_DIR/flare-$service.pid"
    
    # message-ingest/message-orchestrator：启动前确保端口（服务目录默认端口）未被残留进程占用
    if [ "$service" = "message-ingest" ]; then
        free_listen_port 50182
    elif [ "$service" = "message-orchestrator" ]; then
        free_listen_port 50181
    fi

    env_args=(
        "PATH=$PATH"
        "RUST_LOG=$RUST_LOG"
        "NO_PROXY=$NO_PROXY"
        "no_proxy=$no_proxy"
    )
    case "$service" in
        signaling-online)
            # 网关失联交接与服务端吊销推送绑定都要以本服务身份签名调用 push proxy
            # （services.signaling_online.push_proxy，地址来自 registry）；没有私钥时 Online 拒绝启动。
            env_args+=("FLARE_CORE_INTERNAL_CTX_PUBLIC_KEY=$CORE_INTERNAL_PUBLIC_KEY")
            env_args+=("FLARE_CORE_INTERNAL_CTX_PRIVATE_KEY=$CORE_INTERNAL_PRIVATE_KEY") ;;
        signaling-route|capability|push-proxy|media|conversation|storage-reader|sync-orchestrator)
            env_args+=("FLARE_CORE_INTERNAL_CTX_PUBLIC_KEY=$CORE_INTERNAL_PUBLIC_KEY") ;;
        api-gateway)
            env_args+=("FLARE_CORE_INTERNAL_CTX_PRIVATE_KEY=$CORE_INTERNAL_PRIVATE_KEY")
            env_args+=("FLARE_CORE_TOKEN_SUBSCRIBER_SIGNING_KEY=$CORE_TOKEN_SUBSCRIBER_KEY") ;;
        message-ingest)
            # Verifies sends, and signs its own Service identity for the seq floor reads of
            # Storage Reader, as release/supervise-core.toml gives it.
            env_args+=("FLARE_CORE_INTERNAL_CTX_PRIVATE_KEY=$CORE_INTERNAL_PRIVATE_KEY")
            env_args+=("FLARE_CORE_INTERNAL_CTX_PUBLIC_KEY=$CORE_INTERNAL_PUBLIC_KEY") ;;
        message-orchestrator)
            # Signs its own reads (message targets, single-chat members) and verifies the
            # x-flare-ctx of event and action RPCs, as release/supervise-core.toml gives it.
            env_args+=("FLARE_CORE_INTERNAL_CTX_PRIVATE_KEY=$CORE_INTERNAL_PRIVATE_KEY")
            env_args+=("FLARE_CORE_INTERNAL_CTX_PUBLIC_KEY=$CORE_INTERNAL_PUBLIC_KEY") ;;
        push-server|push-worker)
            # broker-isolated Push provenance attests each consumed record as this Cell.
            env_args+=("FLARE_CORE_INTERNAL_CTX_PRIVATE_KEY=$CORE_INTERNAL_PRIVATE_KEY")
            env_args+=("FLARE_CORE_INTERNAL_CTX_PUBLIC_KEY=$CORE_INTERNAL_PUBLIC_KEY") ;;
        admin-gateway)
            env_args+=("FLARE_CORE_INTERNAL_CTX_PUBLIC_KEY=$CORE_INTERNAL_PUBLIC_KEY") ;;
    esac
    case "$service" in
        message-ingest)
            env_args+=("FLARE_CORE_WRITE_PROOF_PRIVATE_KEY=$CORE_WRITE_PROOF_PRIVATE_KEY")
            # WAL replay verifies the proofs it stamped (services.message_ingest.write_proof_public_key).
            env_args+=("FLARE_CORE_WRITE_PROOF_PUBLIC_KEY=$CORE_WRITE_PROOF_PUBLIC_KEY")
            env_args+=("FLARE_CORE__SERVICES__MESSAGE_INGEST__WRITE_PROOF_PUBLIC_KEY=env:FLARE_CORE_WRITE_PROOF_PUBLIC_KEY") ;;
        storage-writer)
            env_args+=("FLARE_CORE_WRITE_PROOF_PUBLIC_KEY=$CORE_WRITE_PROOF_PUBLIC_KEY") ;;
    esac
    case "$service" in
        capability)
            env_args+=("${CORE_CAPABILITY_ENV[@]}" "${CORE_TOKEN_AUTHORITY_ENV[@]}")
            # The plugin resource bridge re-signs the invoking user's context for Core
            # conversation and IM Server group reads, and the card path reads the card's route,
            # with this Cell's key.
            if [ -n "$CORE_CAPABILITY_SIGNS_READS" ]; then
                env_args+=("FLARE_CORE_INTERNAL_CTX_PRIVATE_KEY=$CORE_INTERNAL_PRIVATE_KEY")
                env_args+=("FLARE_CORE__SERVICES__CAPABILITY__INTERNAL_CTX_PRIVATE_KEY=env:FLARE_CORE_INTERNAL_CTX_PRIVATE_KEY")
            fi ;;
    esac
    case "$service" in
        signaling-online)
            [ -z "$CORE_ONLINE_ISSUERS" ] || env_args+=("FLARE_CORE__SERVICES__SIGNALING_ONLINE__CONTROL_ISSUERS=$CORE_ONLINE_ISSUERS")
            [ -z "$CORE_CONTROL_ISSUER_PUBLIC_KEY" ] || env_args+=("FLARE_CORE_CONTROL_ISSUER_PUBLIC_KEY=$CORE_CONTROL_ISSUER_PUBLIC_KEY") ;;
        capability)
            [ -z "$CORE_CAPABILITY_ISSUERS" ] || env_args+=("FLARE_CORE__SERVICES__CAPABILITY__CONTROL_ISSUERS=$CORE_CAPABILITY_ISSUERS")
            [ -z "$CORE_CONTROL_ISSUER_PUBLIC_KEY" ] || env_args+=("FLARE_CORE_CONTROL_ISSUER_PUBLIC_KEY=$CORE_CONTROL_ISSUER_PUBLIC_KEY") ;;
        admin-gateway)
            # This development launcher runs the IM Server gateway on the same host. Keep
            # the management HTTP listener off LAN interfaces by default.
            if [ -n "$CORE_ADMIN_RPC_PRIVATE_KEY" ]; then
                env_args+=("FLARE_CORE_ADMIN_RPC_PRIVATE_KEY=$CORE_ADMIN_RPC_PRIVATE_KEY")
                CORE_ADMIN_RPC_SIGNING_KEY="${CORE_ADMIN_RPC_SIGNING_KEY:-env:FLARE_CORE_ADMIN_RPC_PRIVATE_KEY}"
            fi
            [ -z "$CORE_ADMIN_RPC_SIGNING_KEY" ] || env_args+=("FLARE_CORE__SERVICES__ADMIN_GATEWAY__RPC_SIGNING_KEY=$CORE_ADMIN_RPC_SIGNING_KEY")
            [ -z "$CORE_ADMIN_HTTP_ISSUER_PUBLIC_KEY" ] || env_args+=("FLARE_CORE_ADMIN_HTTP_ISSUER_PUBLIC_KEY=$CORE_ADMIN_HTTP_ISSUER_PUBLIC_KEY")
            [ -z "$CORE_ADMIN_HTTP_ISSUERS" ] || env_args+=("FLARE_CORE__SERVICES__ADMIN_GATEWAY__ISSUERS=$CORE_ADMIN_HTTP_ISSUERS")
            env_args+=("FLARE_CORE__SERVICES__ADMIN_GATEWAY__LISTEN=${FLARE_CORE__SERVICES__ADMIN_GATEWAY__LISTEN:-127.0.0.1:50051}") ;;
    esac
    # A caller-supplied FLARE_CORE_USAGE_NATS_URL turns usage reporting on (storage-writer's file
    # always references it).
    if [ -n "$CORE_USAGE_REQUESTED" ]; then
        case "$service" in
            message-ingest) env_args+=("FLARE_CORE__SERVICES__MESSAGE_INGEST__USAGE=usage") ;;
            push-worker) env_args+=("FLARE_CORE__SERVICES__PUSH_WORKER__USAGE=usage") ;;
            api-gateway) env_args+=("FLARE_CORE__SERVICES__API_GATEWAY__USAGE=usage") ;;
            media) env_args+=("FLARE_CORE__SERVICES__MEDIA__USAGE_NATS=usage") ;;
        esac
    fi

    # 启动服务（使用编译好的二进制，避免并发编译问题）
    start_detached_process "flare-$service-$FLARE_BUILD_PROFILE" "$LOGS_DIR/flare-$service.log" "$CARGO_TARGET_BIN_DIR/$BIN_NAME" "${env_args[@]}"
    service_pid="$DETACHED_PID"
    
    echo $service_pid > "$pid_file"
    if [ "$service" = capability ]; then
        wait_for_listen_port 50110 "capability" || exit 1
    else
        sleep 3
    fi
done

# 等待核心服务启动
echo ""
echo -e "${YELLOW}⏳ 等待核心服务启动...${NC}"
sleep 10

# 检查核心服务是否运行
check_process() {
    local service=$1
    local pid_file="$LOGS_DIR/flare-$service.pid"
    local bin
    bin=$(service_binary_name "$service")
    
    if [ -f "$pid_file" ]; then
        local pid=$(cat "$pid_file")
        if ps -p "$pid" > /dev/null 2>&1; then
            echo -e "${GREEN}   ✓ $service 正在运行 (PID: $pid)${NC}"
            return 0
        elif pgrep -f "$(stack_process_pattern "$CARGO_TARGET_ROOT" "$bin" "$CONFIG_DIR")" > /dev/null 2>&1; then
            local actual_pid
            actual_pid=$(pgrep -f "$(stack_process_pattern "$CARGO_TARGET_ROOT" "$bin" "$CONFIG_DIR")" | head -1)
            echo "$actual_pid" > "$pid_file"
            echo -e "${GREEN}   ✓ $service 正在运行 (PID: $actual_pid)${NC}"
            return 0
        else
            echo -e "${RED}   ✗ $service 启动失败${NC}"
            echo -e "${YELLOW}   查看日志: tail -f $LOGS_DIR/flare-$service.log${NC}"
            return 1
        fi
    else
        echo -e "${RED}   ✗ $service PID 文件不存在${NC}"
        return 1
    fi
}

echo ""
echo -e "${GREEN}📊 核心服务状态检查:${NC}"
CORE_START_FAILURES=0
for service in "${CORE_SERVICES[@]}"; do
    check_process "$service" || CORE_START_FAILURES=1
done

echo ""
if [ "$CORE_START_FAILURES" -ne 0 ]; then
    echo -e "${RED}❌ 核心服务未全部启动，已中止后续网关启动。${NC}"
    exit 1
fi
echo -e "${GREEN}✅ 核心服务启动完成${NC}"
echo ""

# 启动 Access Gateway（根据模式选择单网关或多网关）
if [ "$GATEWAY_MODE" == "single" ]; then
    # 单网关模式：启动单个 signaling-gateway 实例 (Signaling Gateway 服务，位于 flare-signaling/gateway)
    echo -e "${GREEN}🚀 启动 Access Gateway（单网关模式）...${NC}"
    echo ""
    
    # 使用默认端口（从配置文件中读取）
    DEFAULT_WS_PORT=60051
    DEFAULT_GRPC_PORT=60060
    
    # 检查并停止可能存在的旧进程
    pid_file="$LOGS_DIR/flare-access-gateway.pid"
    if [ -f "$pid_file" ]; then
        pid=$(cat "$pid_file")
        if ps -p "$pid" > /dev/null 2>&1; then
            echo -e "${YELLOW}   停止旧的 access-gateway 进程 (PID: $pid)...${NC}"
            kill "$pid" 2>/dev/null || true
            sleep 1
            if ps -p "$pid" > /dev/null 2>&1; then
                kill -9 "$pid" 2>/dev/null || true
            fi
            rm -f "$pid_file"
        else
            rm -f "$pid_file"
        fi
    fi
    
    # 仅清理「在本端口上 LISTEN」的旧 access-gateway（flare-signaling-gateway）。
    # 注意：勿使用 `lsof -ti :port` 无状态过滤——它会把「作为客户端连到该端口」的进程也算进来，
    # 曾误杀 flare-signaling-online（gRPC 在 50061），导致 access-gateway 启动后核心服务缺位。
    check_and_kill_stale_access_gateway_listener() {
        local port=$1
        local pid
        pid=$(lsof -nP -iTCP:"$port" -sTCP:LISTEN -t 2>/dev/null | head -1)
        [ -z "$pid" ] && return 0
        local cmd
        cmd=$(ps -p "$pid" -o args= 2>/dev/null || true)
        case "$cmd" in
            *flare-signaling-gateway*)
                echo -e "${YELLOW}   检测到端口 $port 上旧 access-gateway (PID: $pid)，正在停止...${NC}"
                kill "$pid" 2>/dev/null || true
                sleep 1
                if ps -p "$pid" > /dev/null 2>&1; then
                    kill -9 "$pid" 2>/dev/null || true
                fi
                ;;
            *)
                echo -e "${RED}   错误: 端口 $port 已被其他进程监听 (PID: $pid)，无法启动 access-gateway${NC}"
                echo -e "${YELLOW}   命令行: $cmd${NC}"
                echo -e "${YELLOW}   请结束占用进程或修改网关/服务端口配置后重试。${NC}"
                exit 1
                ;;
        esac
    }
    
    # 检查并清理端口占用（仅旧网关监听）
    check_and_kill_stale_access_gateway_listener "$DEFAULT_WS_PORT"
    check_and_kill_stale_access_gateway_listener "$((DEFAULT_WS_PORT + 1))"  # QUIC port
    check_and_kill_stale_access_gateway_listener "$DEFAULT_GRPC_PORT"
    
    echo -e "${YELLOW}   启动 access-gateway (默认端口)...${NC}"
    echo -e "${BLUE}      WebSocket: $DEFAULT_WS_PORT, QUIC: $((DEFAULT_WS_PORT + 1)), gRPC: $DEFAULT_GRPC_PORT${NC}"
    
    gateway_env_args=(
        "PATH=$PATH"
        "RUST_LOG=$RUST_LOG"
        "NO_PROXY=$NO_PROXY"
        "no_proxy=$no_proxy"
        "FLARE_CORE_TOKEN_SUBSCRIBER_SIGNING_KEY=$CORE_TOKEN_SUBSCRIBER_KEY"
        "FLARE_CORE_INTERNAL_CTX_PRIVATE_KEY=$CORE_INTERNAL_PRIVATE_KEY"
        "FLARE_CORE_INTERNAL_CTX_PUBLIC_KEY=$CORE_INTERNAL_PUBLIC_KEY"
    )
    # WS 60051 / gRPC 60060 come from config/services/flare-signaling-gateway.toml.
    [ -n "$CORE_USAGE_REQUESTED" ] && gateway_env_args+=("FLARE_CORE__SERVICES__SIGNALING_GATEWAY__USAGE_NATS=usage")
    start_detached_process "flare-access-gateway-$FLARE_BUILD_PROFILE" "$LOGS_DIR/flare-access-gateway.log" "$CARGO_TARGET_BIN_DIR/flare-signaling-gateway" "${gateway_env_args[@]}"
    gateway_pid="$DETACHED_PID"
    echo $gateway_pid > "$pid_file"
    sleep 3
    
    # 检查是否启动成功
    if ps -p $(cat "$pid_file") > /dev/null 2>&1; then
        echo -e "${GREEN}      ✓ access-gateway 启动成功 (PID: $(cat $pid_file))${NC}"
    else
        echo -e "${RED}      ✗ access-gateway 启动失败${NC}"
        echo -e "${YELLOW}     查看日志: tail -f $LOGS_DIR/flare-access-gateway.log${NC}"
        exit 1
    fi
    
    echo ""
else
    # 多网关模式：启动多个 signaling-gateway 实例 (Signaling Gateway 服务，位于 flare-signaling/gateway)
    # 注意：access-gateway 已在前面统一编译，这里直接使用编译好的二进制
    echo -e "${GREEN}🚀 启动 Access Gateway（多网关模式）...${NC}"
    echo ""
    
    # 定义多网关配置（使用普通数组，兼容 bash 3.x）
    # 格式: gateway_key:region:gateway_id:ws_port:grpc_port:metrics_port
    # 端口分配规则：
    #   - WebSocket: ws_port (客户端连接)
    #   - QUIC: ws_port + 1 (客户端连接)
    #   - gRPC: grpc_port (服务间调用，直接地址连接)
    # 注意：端口间隔至少 10，避免冲突
    GATEWAYS=(
        "beijing-1:beijing:gateway-beijing-1:60051:60060:19183"
        "shanghai-1:shanghai:gateway-shanghai-1:60070:60080:19184"
    )
    
    for gateway_config in "${GATEWAYS[@]}"; do
        IFS=':' read -r gateway_key region gateway_id ws_port grpc_port metrics_port <<< "$gateway_config"
        
        echo -e "${YELLOW}   启动 $gateway_key (Region: $region, ID: $gateway_id)...${NC}"
        echo -e "${BLUE}      WebSocket: $ws_port, QUIC: $((ws_port + 1)), gRPC: $grpc_port${NC}"
        
        # 检查并停止可能存在的旧进程
        pid_file="$LOGS_DIR/flare-access-gateway-$gateway_key.pid"
        if [ -f "$pid_file" ]; then
            pid=$(cat "$pid_file")
            if ps -p "$pid" > /dev/null 2>&1; then
                echo -e "${YELLOW}     停止旧的 $gateway_key 进程 (PID: $pid)...${NC}"
                kill "$pid" 2>/dev/null || true
                sleep 1
                if ps -p "$pid" > /dev/null 2>&1; then
                    kill -9 "$pid" 2>/dev/null || true
                fi
                rm -f "$pid_file"
            else
                rm -f "$pid_file"
            fi
        fi
        
        # 每个实例自己的 gRPC / WS 端口、网关 ID 与指标端口（两个实例同机，指标口不能都是 19183）。
        gateway_env_args=(
            "PATH=$PATH"
            "RUST_LOG=$RUST_LOG"
            "NO_PROXY=$NO_PROXY"
            "no_proxy=$no_proxy"
            "FLARE_CORE_TOKEN_SUBSCRIBER_SIGNING_KEY=$CORE_TOKEN_SUBSCRIBER_KEY"
            "FLARE_CORE__SERVICES__SIGNALING_GATEWAY__GATEWAY_ID=$gateway_id"
            "FLARE_CORE__SERVICES__SIGNALING_GATEWAY__REGION=$region"
            "FLARE_CORE__SERVICES__SIGNALING_GATEWAY__WS_PORT=$ws_port"
            "FLARE_CORE__SERVICES__SIGNALING_GATEWAY__LISTEN=0.0.0.0:$grpc_port"
            "FLARE_CORE__SERVICES__SIGNALING_GATEWAY__METRICS__LISTEN=0.0.0.0:$metrics_port"
            "FLARE_CORE_INTERNAL_CTX_PRIVATE_KEY=$CORE_INTERNAL_PRIVATE_KEY"
            "FLARE_CORE_INTERNAL_CTX_PUBLIC_KEY=$CORE_INTERNAL_PUBLIC_KEY"
        )
        [ -n "$CORE_USAGE_REQUESTED" ] && gateway_env_args+=("FLARE_CORE__SERVICES__SIGNALING_GATEWAY__USAGE_NATS=usage")
        start_detached_process "flare-access-gateway-$gateway_key-$FLARE_BUILD_PROFILE" "$LOGS_DIR/flare-access-gateway-$gateway_key.log" "$CARGO_TARGET_BIN_DIR/flare-signaling-gateway" "${gateway_env_args[@]}"
        gateway_pid="$DETACHED_PID"
        echo $gateway_pid > "$pid_file"
        sleep 3
        
        # 检查是否启动成功
        if ps -p $(cat "$pid_file") > /dev/null 2>&1; then
            echo -e "${GREEN}      ✓ $gateway_key 启动成功 (PID: $(cat $pid_file))${NC}"
        else
            echo -e "${RED}      ✗ $gateway_key 启动失败${NC}"
            echo -e "${YELLOW}     查看日志: tail -f $LOGS_DIR/flare-access-gateway-$gateway_key.log${NC}"
            exit 1
        fi
        
        echo ""
    done
fi

echo ""
echo -e "${BLUE}========================================${NC}"
echo -e "${GREEN}✅ Flare IM Core 所有服务启动完成！${NC}"
echo -e "${BLUE}========================================${NC}"
echo ""

# 等待服务完全启动（signaling-route 依赖 conversation，需等端口就绪）
echo -e "${YELLOW}⏳ 等待服务完全启动并检查状态...${NC}"

wait_for_listen_port 50090 "conversation" 90 || true
wait_for_listen_port 50062 "signaling-route" 90 || true
sleep 2

# 调用检查脚本
echo ""
"$SCRIPT_DIR/check_services.sh"
CHECK_RESULT=$?

echo ""
echo -e "${YELLOW}📝 使用说明:${NC}"
echo ""

if [ "$GATEWAY_MODE" == "single" ]; then
    echo "连接到网关:"
    echo "   ${GREEN}NEGOTIATION_HOST=localhost:60051 cargo run --example chatroom_client -- user1${NC}"
    echo ""
else
    echo "1. 连接到北京网关:"
    echo "   ${GREEN}NEGOTIATION_HOST=localhost:60051 cargo run --example chatroom_client -- user1${NC}"
    echo ""
    echo "2. 连接到上海网关:"
    echo "   ${GREEN}NEGOTIATION_HOST=localhost:60070 cargo run --example chatroom_client -- user2${NC}"
    echo ""
fi

echo "3. 业务系统推送消息:"
echo "   ${GREEN}cargo run --example business_push_client${NC}"
echo ""
echo -e "${YELLOW}📋 服务日志:${NC}"
if [ "$GATEWAY_MODE" == "single" ]; then
    echo "   - Access Gateway: tail -f $LOGS_DIR/flare-access-gateway.log"
else
    echo "   - Access Gateway (北京): tail -f $LOGS_DIR/flare-access-gateway-beijing-1.log"
    echo "   - Access Gateway (上海): tail -f $LOGS_DIR/flare-access-gateway-shanghai-1.log"
fi
echo "   - Message Orchestrator: tail -f $LOGS_DIR/flare-message-orchestrator.log"
echo "   - Push Server: tail -f $LOGS_DIR/flare-push-server.log"
echo ""
echo -e "${YELLOW}📁 所有日志文件位置:${NC}"
echo "   $LOGS_DIR/"
echo ""
echo -e "${YELLOW}🛑 停止所有服务:${NC}"
echo "   ${RED}./scripts/stop_server.sh${NC}"
echo ""

# 如果检查失败，返回非零退出码
if [ $CHECK_RESULT -ne 0 ]; then
    exit 1
fi
