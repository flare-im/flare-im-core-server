# Flare IM Core 脚本使用指南

本文档介绍 Flare IM Core 项目中所有脚本的使用方法和命令。

## 目录

- [快速开始](#快速开始)
- [脚本说明](#脚本说明)
- [服务启动](#服务启动)
- [多网关部署](#多网关部署)
- [客户端连接](#客户端连接)
- [服务检查](#服务检查)
- [数据库迁移](#数据库迁移)
- [常见问题](#常见问题)

---

## 快速开始

### 1. 启动基础设施服务

```bash
cd deploy
docker compose up -d
```

这将启动以下基础设施服务：
- Redis (端口 26379)
- PostgreSQL (端口 25432)
- JetStream (端口 29092)
- Consul (端口 28500)

### 2. 启动 IM Core（二选一）

**业务中立（默认推荐，无业务系统 Hook）：**

```bash
./scripts/start_server_core.sh
```

**集成业务系统 gRPC PreSend Hook：**

```bash
# 先启动业务系统 gRPC Hook 服务，并确保它可通过服务发现或固定 endpoint 访问

# 再启动 IM Core（业务系统 Hook 模式）
cd ../flare-im-core-server && ./scripts/start_server.sh
```

Hook 配置文件：

| 文件 | 说明 |
|------|------|
| `config/hooks.core.toml` | 空 Hook，纯 IM 链路 |
| 业务系统 Hook 配置 | 业务系统 gRPC PreSend → `discovery://business-policy-hook` |
| `config/hooks.toml` | 运行时 symlink 目标（由启动脚本写入） |

### 3. 启动客户端（示例）

```bash
# 启动第一个客户端
cargo run --example chatroom_client -- user1

# 启动第二个客户端（新终端）
cargo run --example chatroom_client -- user2
```

### 4. 验证消息收发读链路

消息流烟测只走对外入口（经 Edge 的 HTTPS），只调 Core 自己的接口，需要 Edge + Core + PostgreSQL，不起任何业务服务：用绑定到隔离 `e2e-` 应用的应用凭据经 Core api-gateway 的 `/api/v1/auth/tokens` 给两个一次性用户签发接入令牌，再用发送方令牌经 Core api-gateway 发送一条单聊消息、经会话列表回读，最后在数据库容器内以只读事务核对落库：

```bash
SMOKE_BASE_URL=https://im.example.test:18443 \
SMOKE_CA_FILE=/path/to/edge-ca.pem \
SMOKE_APP_ID=e2e-0123456789abcdef0123 \
SMOKE_APP_ID=<绑定该应用的应用凭据 id> \
SMOKE_APP_SECRET_FILE=/path/to/app-secret \
SMOKE_PG_CONTAINER=<postgres 容器名> \
./scripts/smoke_message_flow.sh
```

脚本检查：
- 发送：`POST {Edge}/api/api/v1/messages/send` 成功并返回正的会话序号，Bearer 为 Core 签发的接入令牌
- 回读：收发双方 `GET {Edge}/api/api/v1/conversations` 中该会话的 `max_seq` 不低于发送序号
- 持久化：`messages` 有该条记录，`message_write_ledger.write_state` 至少达到 `archive_persisted`

约束：应用只接受 `e2e-<20 位小写十六进制>`，须已在 Core 应用投影里生效，不接受默认应用 `0`；应用凭据密钥只从 `SMOKE_APP_SECRET_FILE`（600 权限）读取，令牌与密钥不进命令行参数、不回显。全部参数见 `./scripts/smoke_message_flow.sh --help`，脚本自检为 `python3 scripts/test_smoke_message_flow.py`。

带签名的 gRPC 模式（`--mode grpc`，DEP-06）直连单容器 Core 的 Message Ingest，由 `tools/flare-smoke-grpc` 执行：

```bash
SMOKE_APP_ID=e2e-0123456789abcdef0123 \
SMOKE_GRPC_INGEST_ENDPOINT=http://core:50182 \
SMOKE_GRPC_SENDER_ID=<用户 A> SMOKE_GRPC_RECIPIENT_ID=<已是好友的用户 B> \
SMOKE_GRPC_SIGNING_KEY_FILE=<600 文件：FLARE_CORE_INTERNAL_CTX_PRIVATE_KEY 的值> \
SMOKE_GRPC_DB_HOST=postgres SMOKE_GRPC_DB_USER=flare_core_app \
SMOKE_GRPC_DB_PASSWORD_FILE=<600 文件：该角色口令> \
./scripts/smoke_message_flow.sh --mode grpc [--dry-run]
```

- 发送：`MessageSendService/SendMessage` 只带 `x-flare-ctx`，用 Cell 内部签名私钥在 flare-smoke-grpc 进程内签名（actor_type=user，60 s 有效）；不存在未签名路径，也不发旧的身份元数据。
- 回读与落库确认：Core 的 conversation/storage-reader 读接口只认未签名的身份元数据，所以不调用它们，改走只读数据库会话（启动参数 `default_transaction_read_only=on`，每轮 `BEGIN TRANSACTION READ ONLY` 后 ROLLBACK）：`messages` 恰好 1 行、`message_write_ledger` 至少 `archive_persisted`、收发双方的会话 seq 不低于发送序号（与 Core 会话列表同口径：会话与成员未删除，seq 取 `conversations.last_message_seq` 与该成员可见范围内消息最大 seq 的较大者；前者非 0 应用恒为 NULL，不能单独作判据）。数据库连不上时不发送。
- 秘密：私钥与口令只从 600 普通文件读取，不进 argv、环境变量与输出；默认/弱口令（如 `flare123`、短于 16 字符、含角色名）一律拒绝；环境里出现 `PGPASSWORD`、`DATABASE_URL` 等也拒绝。
- 运行位置：gRPC 端口只在 compose 内网可达，在一次性网内探针容器里运行，探针的创建方式与 linux/aarch64 二进制的离线构建见 flare-im-deploy `tests/stack/grpc_smoke_probe.py`。`--dry-run` 只校验设置、加载私钥试签、检查口令策略并打印计划，不建任何连接。
- 自检：`cargo test -p flare-smoke-grpc`（含与 Ingest 同样验签的本地假服务；去掉签名时这些用例失败），带 Core 迁移的一次性库上另有 `--ignored` 的只读回读用例。

### 能力插件生命周期冒烟

`smoke_plugin_lifecycle.sh` 用开源插件样例 `examples/capability_link_preview` 走完一个能力插件的生命周期：带平台签的注册凭据自登记 → 没有授权投影时调用被拒 → 控制面下发授权投影（另一把密钥签的被拒）→ 经核心 Dispatch 调通（插件验过核心签的调用票据）→ 撤销后被拒 → 短租约到期后被拒 → 退出即从路由簿摘除，共 7 项。Nightly E2E 每天跑一次。

核心的远程插件调用只认控制面下发、平台签名、带租约的插件授权投影；开源栈没有控制面，由 `examples/capability_dev_control` 在本机扮演它（注册凭据交换、授权投影），并用 Cell 私钥签调用方身份。Core 只按已有配置项信任夹具现生成的密钥，没有开发开关，也不跳过任何校验：

```bash
./scripts/smoke_plugin_lifecycle.sh --prepare /tmp/plugin-smoke   # 空目录；现生成平台密钥与调用票据密钥
set -a; . /tmp/plugin-smoke/core.env; set +a                     # FLARE_CORE_CONTROL_ISSUER_PUBLIC_KEY、FLARE_CORE_PLUGIN_CALL_KEY_ID / _SIGNING_KEY
./scripts/start_server.sh
PLUGIN_SMOKE_DIR=/tmp/plugin-smoke ./scripts/smoke_plugin_lifecycle.sh
```

- 只需要带库运行的 capability（默认 `127.0.0.1:50110`）；Cell 私钥取 `start_server.sh` 用的那把（`FLARE_INTERNAL_CTX_KEY_DIR`，缺省 `logs/.dev-internal-context`）。
- 每次运行用新应用 `plugin-smoke-<随机>`，不受上一次留下的登记与投影影响；插件与凭据交换的日志在 `logs/plugin-smoke/`。
- 缺夹具目录、Cell 私钥或 capability 未监听时直接失败，不跳过。
- 样例单测：`cargo test -p flare-im-core-examples --example capability_link_preview --example capability_dev_control`（票据校验、清单、注册凭据绑定请求体、投影租约）。

---

## 脚本说明

### 核心启动脚本

| 脚本 | 说明 | 用途 |
|------|------|------|
| `start_server.sh` | 启动所有核心服务 | 通用入口；可配合 `FLARE_HOOKS_PROFILE` |
| `start_server_core.sh` | 业务中立启动 | `hooks.core.toml`，**不**注册业务系统 Hook |
| `stop_server.sh` | 停止所有服务 | 停止全栈 |

### 辅助脚本

| 脚本 | 说明 | 用途 |
|------|------|------|
| `check_services.sh` | 检查服务状态 | 验证服务是否正常运行 |
| `start_client.sh` | 启动客户端 | 快速启动聊天客户端 |
| `dev_reset_db.sh` | 显式开发重置 | 删除 Core 数据；仅 make dev-reset + FLARE_ALLOW_DEV_RESET=1 |
| `backfill_conversation_last_message_seq.sql` | 会话 `last_message_seq` 存量回填 | 按应用对齐、只升不降、可重复执行；用法与不覆盖的范围见文件头 |
| `smoke_message_flow.sh` | 消息流烟测 | 经 Edge 发送一条消息，检查会话回读、落库与 ledger；`--mode grpc` 带签名直连 Message Ingest，只读数据库回读 |
| `smoke_plugin_lifecycle.sh` | 能力插件生命周期冒烟 | 登记、授权投影、调用票据、撤销、租约到期、注销共 7 项；`--prepare DIR` 先现生成夹具密钥 |
| `check_memory_budget.sh` | 校验容器内存预算现状 | 每容器都设 `mem_limit`、上限之和不超过物理内存 |
| `plan_mem_budget.py` | 计算最优内存预算 | 按物理内存/核数推算最优 `mem_limit` 与 PostgreSQL 内存参数（`shared_buffers`/`effective_cache_size` 等），经 `.env` 覆盖 `release/docker-compose.infra.yml` 默认值 |

---

## 服务启动

### 启动所有核心服务

```bash
./scripts/start_multi_gateway.sh
```

**功能**：
- 检查基础设施服务状态（Redis、PostgreSQL、JetStream、Consul）
- 清理旧进程（防止端口冲突）
- 按依赖顺序启动所有核心服务
- 启动多地区 Access Gateway 实例（北京、上海）
- 检查服务启动状态

**服务启动顺序**：
1. `signaling-online` - 在线状态服务（端口 50061）
2. `signaling-route` - 路由目录服务（端口 50062）
3. `capability`（`flare-capability`）- Hook 与能力插件（gRPC 端口见应用 `config`）
4. `conversation` - 会话管理服务（端口 50090）
5. `message-ingest` - 消息摄入服务（端口 50182）
6. `message-orchestrator` - 消息编排服务（端口 50181）
7. `storage-writer` - 消息持久化服务（JetStream 消费者，不注册到服务注册中心）
8. `storage-reader` - 消息读模型服务（端口 60083）
9. `sync-orchestrator` - 同步编排服务（端口 60084）
10. `push-server` - 消息推送服务（JetStream 消费者，不注册到服务注册中心）
11. `push-worker` - 推送 worker（JetStream 消费者，不注册到服务注册中心）
12. `media` - 媒体服务（端口 60081）
13. `access-gateway` - 客户端接入网关（默认实例，端口 60051）
14. `api-gateway` - 业务系统统一入口（端口 50050）
15. `access-gateway-beijing-1` - 北京网关实例（端口 60051）
16. `access-gateway-shanghai-1` - 上海网关实例（端口 60052）

**日志位置**：
- 所有服务日志保存在 `/tmp/flare-<service-name>.log`
- 多网关实例日志：`/tmp/flare-access-gateway-<gateway-key>.log`
- 查看日志：`tail -f /tmp/flare-<service-name>.log`

**停止服务**：
```bash
# 使用停止脚本（推荐）
./scripts/stop_multi_gateway.sh

# 或手动停止（查找并杀死进程）
pkill -f "flare-"
```

---

## 多网关部署

### 使用统一启动脚本（推荐）

```bash
# 启动所有核心服务 + 多地区网关
./scripts/start_multi_gateway.sh
```

**功能**：
- 检查基础设施服务状态
- 启动所有核心服务
- 自动启动两个不同地区的 Access Gateway 实例：
  - 北京网关：`gateway-beijing-1`（端口 60051）
  - 上海网关：`gateway-shanghai-1`（端口 60052）

**停止所有服务**：
```bash
./scripts/stop_multi_gateway.sh
```

### 手动启动多个网关（高级用法）

如果需要单独启动额外的网关实例，可以使用环境变量：

```bash
# 北京网关（终端1）；密钥先 source scripts/start_server.sh 生成的 logs/dev.env
FLARE_CORE__SERVICES__SIGNALING_GATEWAY__GATEWAY_ID=gateway-beijing-1 \
FLARE_CORE__SERVICES__SIGNALING_GATEWAY__REGION=beijing \
cargo run -p flare-signaling-gateway --bin flare-signaling-gateway -- --config config

# 上海网关（终端2）：gRPC、WS 与指标端口都要和北京错开
FLARE_CORE__SERVICES__SIGNALING_GATEWAY__GATEWAY_ID=gateway-shanghai-1 \
FLARE_CORE__SERVICES__SIGNALING_GATEWAY__REGION=shanghai \
FLARE_CORE__SERVICES__SIGNALING_GATEWAY__WS_PORT=60070 \
FLARE_CORE__SERVICES__SIGNALING_GATEWAY__LISTEN=0.0.0.0:60080 \
FLARE_CORE__SERVICES__SIGNALING_GATEWAY__METRICS__LISTEN=0.0.0.0:19184 \
cargo run -p flare-signaling-gateway --bin flare-signaling-gateway -- --config config
```

**覆盖变量说明**（`services.signaling_gateway` 的字段，见 config/README.md）：
- `GATEWAY_ID` - 网关唯一标识（如：`gateway-beijing-1`）
- `REGION` - 网关所在地区（如：`beijing`、`shanghai`）
- `WS_PORT` - WebSocket 端口（默认 60051，QUIC 为 +1）；`LISTEN` - gRPC 监听（默认 0.0.0.0:60060）

**注意事项**：
- 多网关部署需要先启动核心服务（signaling-online、message-orchestrator、push-server）
- 每个网关需要不同的端口
- 网关ID和地区信息会注册到 Signaling Online，用于跨地区路由

---

## 客户端连接

### 启动聊天客户端

```bash
# 方式1：使用启动脚本
./scripts/start_client.sh user1

# 方式2：直接使用 cargo
cargo run --example chatroom_client -- user1
```

### 连接到指定网关

```bash
# 连接到北京网关
NEGOTIATION_HOST=localhost:60051 \
cargo run --example chatroom_client -- user1

# 连接到上海网关
NEGOTIATION_HOST=localhost:60052 \
cargo run --example chatroom_client -- user2
```

### 业务系统推送消息

```bash
# 通过 API Gateway 推送消息给所有在线用户
cargo run --example business_push_client

# 推送给指定用户
USER_IDS=user1,user2 \
cargo run --example business_push_client

# 自定义消息内容
MESSAGE_CONTENT="Hello from business system" \
cargo run --example business_push_client
```

**环境变量说明**：
- `NEGOTIATION_HOST` - 网关地址（格式：`host:port`）
- `GATEWAY_ENDPOINT` - API Gateway 地址（默认：`http://localhost:50050`）
- `MESSAGE_CONTENT` - 消息内容
- `USER_IDS` - 目标用户ID列表（逗号分隔，为空则推送给所有在线用户）
- `TOKEN_SECRET` - JWT Token 密钥；必须显式提供并与网关签名密钥一致，或直接提供 `TOKEN`
- `APP_ID` - 应用ID（默认：`0`）
- `BUSINESS_USER_ID` - 业务系统用户ID（默认：`business-system`）

---

## 服务检查

### 检查服务状态

```bash
./scripts/check_services.sh
```

**功能**：
- 检查基础设施服务（Redis、PostgreSQL、JetStream）
- 检查核心服务进程状态
- 显示服务日志位置

### 手动检查服务

```bash
# 检查进程是否运行
ps aux | grep flare-

# 检查端口是否监听
lsof -i :50061  # signaling-online
lsof -i :50062  # signaling-route
lsof -i :50110  # flare-capability（若配置为该端口）
lsof -i :50090  # conversation
lsof -i :50182  # message-ingest
lsof -i :50181  # message-orchestrator
lsof -i :60083  # storage-reader
lsof -i :60084  # sync-orchestrator
lsof -i :60081  # media
lsof -i :50091  # push-proxy（push-server 是队列消费者）
lsof -i :60051  # access-gateway
lsof -i :50050  # api-gateway

# 检查 Redis 连接
redis-cli -h localhost -p 26379 ping

# 检查 PostgreSQL 连接
psql -h localhost -p 25432 -U flare -d flare2 -c "SELECT 1;"

# 检查 JetStream
jetstream-broker-api-versions --bootstrap-server localhost:29092
```

### 消息流烟测

参数与检查项见上文「验证消息收发读链路」。Edge 证书名与连接地址不同（例如按 IP 连本机映射端口）时，用 `SMOKE_SERVER_NAME` 指定 SNI 与 Host：

```bash
SMOKE_BASE_URL=https://127.0.0.1:18443 \
SMOKE_SERVER_NAME=im.example.test \
SMOKE_CA_FILE=/path/to/edge-ca.pem \
SMOKE_APP_ID=e2e-0123456789abcdef0123 \
SMOKE_PG_CONTAINER=<postgres 容器名> \
./scripts/smoke_message_flow.sh
```

---

## 数据库初始化

发布前只有一个初始模型：全新库用 `flare-core-initialize` 按 `initial/schema.sql` 建（见 `initial/README.md`）；
已有的开发 / 测试库改结构后直接重建（`make dev-reset`，见 `scripts/dev_reset_db.sh`），不写迁移、不打补丁。

---

## 常见问题

### 1. 端口被占用

**问题**：服务启动失败，提示端口被占用

**解决方案**：
```bash
# 查找占用端口的进程
lsof -i :<port>

# 停止旧进程
pkill -f "flare-<service-name>"

# 或使用启动脚本自动清理
./scripts/start_multi_gateway.sh
```

### 2. 基础设施服务未启动

**问题**：核心服务无法连接 Redis、PostgreSQL 或 JetStream

**解决方案**：
```bash
# 检查基础设施服务状态
./scripts/check_services.sh

# 启动基础设施服务
cd deploy && docker compose up -d

# 等待服务就绪（约10秒）
sleep 10
```

### 3. 多网关部署时用户无法收到消息

**问题**：用户连接到不同网关，但无法收到对方的消息

**解决方案**：
1. 确保 Signaling Online 服务正常运行
2. 检查网关是否正确注册到 Signaling Online：
   ```bash
   # 查看 Redis 中的在线状态
   redis-cli -h localhost -p 26379 KEYS "conversation:*"
   ```
3. 检查 Push Server 日志：
   ```bash
   tail -f /tmp/flare-push-server.log | grep -E "(gateway|routing)"
   ```
4. 确保 Push Server 配置了正确的 `signaling_endpoint` 和 `gateway_endpoints`

### 4. Flare Capability 无法连接数据库 / 缺表 / 缺授权

**问题**：`flare-capability` 启动失败，或报 `capability_service_settings` 不存在、或 `user capability grant missing`（`PostgresCapabilityPolicy`）

**说明**：表结构与系统种子只在唯一初始模型 **`initial/schema.sql`** + **`initial/seeds.sql`**，由 `flare-core-initialize` 建库（开发库用 `make dev-reset` 删库重建）。

**排查**：
```bash
# 检查 PostgreSQL 是否运行
docker ps | grep postgres

# 检查数据库连接
psql -h localhost -p 25432 -U flare -d flare2

# 设置数据库URL（如果使用环境变量）
export DATABASE_URL="postgresql://flare:flare123@localhost:25432/flare2"
```

### 5. 客户端无法连接到网关

**问题**：客户端连接失败，提示连接超时

**解决方案**：
1. 检查 Access Gateway 是否运行：
   ```bash
   ps aux | grep flare-access-gateway
   tail -f /tmp/flare-access-gateway.log
   ```
2. 检查网关端口是否正确：
   ```bash
   lsof -i :60051  # 默认端口
   ```
3. 检查防火墙设置
4. 使用正确的 `NEGOTIATION_HOST` 环境变量

---

## 服务端口列表

| 服务 | 端口 | 说明 |
|------|------|------|
| signaling-online | 50061 | 在线状态服务 gRPC |
| signaling-route | 50062 | 路由目录服务 gRPC |
| capability（flare-capability） | 见 `config` | Hook 扩展与能力插件 gRPC |
| conversation | 50090 | 会话管理服务 gRPC |
| message-orchestrator | 50181 | 消息编排服务 gRPC |
| push-proxy | 50091 | 推送代理 gRPC；push-server 是队列消费者 |
| access-gateway | 60051 | 客户端接入网关（WebSocket/QUIC） |
| access-gateway-grpc | 60053 | 客户端接入网关 gRPC（port + 2） |
| api-gateway | 50050 | 业务系统统一入口 gRPC |
| Redis | 26379 | Redis 服务 |
| PostgreSQL | 25432 | PostgreSQL 服务 |
| JetStream | 29092 | JetStream 服务（外部端口） |
| Consul | 28500 | 服务注册 / 配置中心 |

---

## 日志查看

### 查看所有服务日志

```bash
# 实时查看服务日志
tail -f /tmp/flare-*.log

# 查看特定服务日志
tail -f /tmp/flare-signaling-online.log
tail -f /tmp/flare-message-orchestrator.log
tail -f /tmp/flare-push-server.log
tail -f /tmp/flare-access-gateway.log
tail -f /tmp/flare-api-gateway.log
```

### 过滤日志内容

```bash
# 查看 Push Server 的路由日志
tail -f /tmp/flare-push-server.log | grep -E "(gateway|routing|Found.*online)"

# 查看 Message Orchestrator 的消息处理日志
tail -f /tmp/flare-message-orchestrator.log | grep -E "(message|jetstream|hook)"

# 查看 Access Gateway 的连接日志
tail -f /tmp/flare-access-gateway.log | grep -E "(connect|disconnect|login)"
```

---

## 环境变量参考

### 核心服务环境变量

| 变量名 | 说明 | 默认值 |
|--------|------|--------|
| `FLARE_CORE__SERVICES__SIGNALING_GATEWAY__GATEWAY_ID` | Signaling Gateway 唯一标识 | 自动生成 |
| `FLARE_CORE__SERVICES__SIGNALING_GATEWAY__REGION` | Signaling Gateway 所在地区 | 无 |
| `FLARE_CORE__SERVICES__SIGNALING_GATEWAY__WS_PORT` | WebSocket 端口 | 60051 |
| `FLARE_CORE_POSTGRES_URL`、`FLARE_CORE_<资源>_REDIS_URL`、`FLARE_CORE_NATS_URL` | 连接串（密钥，config/base.toml 的 `env:` 引用） | `start_server.sh` 写进 `logs/dev.env` |

### 客户端环境变量

| 变量名 | 说明 | 默认值 |
|--------|------|--------|
| `NEGOTIATION_HOST` | 网关地址（格式：`host:port`） | `localhost:60051` |
| `GATEWAY_ENDPOINT` | API Gateway 地址 | `http://localhost:50050` |
| `MESSAGE_CONTENT` | 消息内容 | `Hello from business system` |
| `USER_IDS` | 目标用户ID列表（逗号分隔） | 空（推送给所有在线用户） |
| `TOKEN_SECRET` | JWT Token 密钥 | 必须显式提供，或直接提供 `TOKEN` |
| `APP_ID` | 应用ID | `0` |
| `BUSINESS_USER_ID` | 业务系统用户ID | `business-system` |

---

## 完整示例

### 示例1：单地区部署

```bash
# 1. 启动基础设施
cd deploy && docker compose up -d

# 2. 启动所有核心服务（包括多网关实例）
cd ../flare-im-core-server
./scripts/start_multi_gateway.sh

# 3. 等待服务启动（约15秒）
sleep 15

# 4. 启动客户端（连接到默认网关）
cargo run --example chatroom_client -- user1

# 5. 在另一个终端启动第二个客户端
cargo run --example chatroom_client -- user2
```

### 示例2：多地区部署

```bash
# 1. 启动基础设施
cd deploy && docker compose up -d

# 2. 启动所有核心服务（包括多网关实例）
cd ../flare-im-core-server
./scripts/start_multi_gateway.sh

# 3. 等待服务启动（约15秒）
sleep 15

# 5. 连接到北京网关
NEGOTIATION_HOST=localhost:60051 \
cargo run --example chatroom_client -- user1

# 6. 连接到上海网关（新终端）
NEGOTIATION_HOST=localhost:60052 \
cargo run --example chatroom_client -- user2

# 7. 业务系统推送消息（新终端）
cargo run --example business_push_client
```

### 示例3：业务系统集成

```bash
# 1. 确保所有服务已启动
./scripts/check_services.sh

# 2. 通过 API Gateway 推送消息给所有在线用户
cargo run --example business_push_client

# 3. 推送给指定用户
USER_IDS=user1,user2 \
MESSAGE_CONTENT="Custom message" \
cargo run --example business_push_client

# 4. 使用自定义 API Gateway 地址
GATEWAY_ENDPOINT=http://localhost:50050 \
cargo run --example business_push_client
```

---

## 相关文档

- [架构总览](../docs/01-architecture-overview.md)
- [消息模型与通知持久化](../docs/03-message-model-and-notification-persistence.md)

---

**最后更新**：2025-11-17
**维护者**：Flare IM Core Team

## 测试脚本
```
# 默认（非调试）
./scripts/start_server.sh single

# 调试模式，所有服务打 trace 日志（含 SQL）
./scripts/start_server.sh single debug

# 自定义 RUST_LOG 再开调试（例如只看 sqlx）
RUST_LOG=info,sqlx=trace ./scripts/start_server.sh single debug
```

## 本地服务日志容量限制

`start_server.sh` 默认使用业务 `info` 和 `async_nats=warn` 等第三方降噪过滤。显式设置的 `RUST_LOG` 仍优先；修改过滤后需要重启服务才会生效。

所有由此脚本启动的核心服务通过 `lib/rotating_service.py` 写入 stdout/stderr。每个日志文件默认最多 20 MiB，保留 `.1`～`.3` 三份历史，每个服务合计最多 80 MiB。写入按字节计数，因此超长单行也不会突破文件上限。旧的大日志在接管时仅保留末尾 20 MiB。

可在启动前设置 `FLARE_LOG_MAX_BYTES`（正整数，单位字节）和 `FLARE_LOG_BACKUPS`（非负整数）。PID 文件记录日志包装进程；停止信号会转发给服务进程组，15 秒未退出则终止进程组。日志 `.lock` 文件用于防止多个包装进程写同一文件，不应在运行中删除。启动服务需要 Python 3。直接运行二进制、其他启动脚本或手动重定向不会自动获得此轮转保护。

验证：`python3 scripts/lib/test_rotating_service.py`。
