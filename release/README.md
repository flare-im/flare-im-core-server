# Flare IM Core 4C4G 云服务器发布包

这个目录用于生成并远程管理单台 4 核 4G 云服务器上的 Flare IM Core 快速部署测试包。目标是验证业务中立 IM Core 的核心链路，而不是把本地开发全家桶原样搬到小机器上。

日常运维入口只有一个：

```bash
cp release/deploy.env.example release/deploy.env
$EDITOR release/deploy.env
./release/flarectl.sh deploy --smoke
```

它会读取 `release/deploy.env`，在本机生成发布包、上传到服务器、切换 `current` 版本、启动服务，并可选运行 smoke 测试。服务器上的内部配置文件仍然存在，但不作为常规操作界面。

## 架构取舍

保留必需组件：

- `consul`: 服务注册发现
- `redis`（后端为 Dragonfly）: 在线状态、token、WAL/cache、seq 高水位。多核 shard-per-thread、RESP 兼容，服务名/连接串不变；快照持久化（无 AOF），noeviction 保护无 TTL 的 seq 键
- `postgres/timescaledb`: 消息、账本、会话、媒体元数据主存储
- `nats/jetstream`: 默认 MQ 后端
- `rustfs`: 必需对象存储
- Flare IM Core release 二进制：消息摄入、编排、存储读写、同步、推送、媒体、API/access gateway 等

默认不启动：

- Kafka：4G 机器上不作为快速测试默认 MQ
- Prometheus/Loki/Tempo/Grafana：快速发布包先用本地日志和 smoke 脚本做门禁
- Strom SFU 插件：RTC 能力后续作为独立插件部署

## 生成发布包

通常不需要手动生成发布包，`flarectl.sh deploy` 会自动生成。需要离线包时，在构建机器上执行，推荐不要在 4G 云服务器上现场编译：

```bash
cd /path/to/flare-im/flare-im-core
./release/scripts/build_linux_bundle_docker.sh --jobs 1
```

`flarectl.sh deploy` 默认使用 `--build-mode auto`：Linux 构建机直接本机打包；macOS 等非 Linux 构建机会通过 Docker 生成 `linux/amd64` 发布包，避免把 Mach-O/Darwin 二进制上传到 Ubuntu 服务器。也可以显式指定：

```bash
./release/flarectl.sh deploy --build-mode docker --smoke
./release/flarectl.sh deploy --build-mode host --smoke
```

Docker 打包需要本机 Docker。国内网络拉 crate 较慢时可配置 Cargo sparse 镜像：

```bash
export FLARE_DOCKER_CARGO_REGISTRY_MIRROR='sparse+https://mirrors.ustc.edu.cn/crates.io-index/'
./release/scripts/build_linux_bundle_docker.sh --jobs 1
```

### ⚠️ 40G 的生产机装不下本仓的 Rust 构建

实测结论，别再试了：

| 尝试 | 结果 |
| --- | --- |
| 全量重编 15 个二进制 | 编到 488 个 crate 时磁盘剩 1.5G，被熔断中止 |
| 只重编 4 个受影响的服务 | 编到 123 个 crate 就撞线——**没省下来** |

为什么定向构建也不行：4 个服务和 15 个服务**共享同一批依赖**，
真正吃磁盘的是那 500 多个依赖 crate 的编译产物，不是最后几个链接步骤。
而且为腾空间 `docker builder prune` 会把 cargo 缓存一起清掉，
下一次构建从零开始，反而更吃磁盘——越清越糟。

**正确做法：在别处构建，只把镜像推过去。**

```bash
# 1) 在开发机构建（跨架构时加 --platform linux/amd64）
podman build --platform linux/amd64 --build-arg CARGO_BUILD_JOBS=4 \
  -f flare-im-core-server/release/Dockerfile -t flare-im-core:<tag> .

# 2) 导出并推送（631MB 镜像压缩后约 200MB）
podman save flare-im-core:<tag> | gzip | \
  ssh <server> 'gunzip | docker load'

# 3) 服务器上只需切 tag 重启，不需要任何构建空间
```

生产机的磁盘账（40G）：生产数据约 2.8G + 运行镜像约 1.8G + 构建源码树约 1.2G，
可用只剩 3~5G，而一次冷构建峰值要 8G——差一倍，靠清理补不上。

### 小盘机器上的增量构建（仅在构建机上有意义）

全量重编 15 个二进制的构建缓存峰值约 **8GB**。40G 的机器扣掉生产数据、
运行镜像和源码树之后通常只剩 4~5GB——**实测会在编译中途撞上磁盘不足**，
而这台机器同时跑着整套生产容器，磁盘打满是要命的。

绝大多数改动只影响少数服务，用 `Dockerfile.partial` 只重编它们，
产物叠到已有的完整镜像上：

```bash
docker build \
  --build-arg BASE_IMAGE=flare-im-core:<上一个完整镜像的 tag> \
  --build-arg BUILD_PACKAGES="-p flare-signaling-gateway -p flare-storage-writer" \
  --build-arg APT_MIRROR=mirrors.aliyun.com \
  --build-arg CARGO_REGISTRY_MIRROR=https://mirrors.aliyun.com/crates.io-index/ \
  --build-arg CARGO_BUILD_JOBS=2 \
  -f flare-im-core-server/release/Dockerfile.partial -t flare-im-core:<新tag> .
```

⚠️ `BASE_IMAGE` 必须是**同一份源码基线**产出的完整镜像。基线不确定时
（比如中间改过共享 crate 又没全量重编过）老老实实走全量，
否则新旧二进制混在一起，问题极难查。

⚠️ 增量镜像会继承 `BASE_IMAGE` 的 `HEALTHCHECK`。`ca9c41a` 之后的完整镜像自带
supervisor 健康检查，而 118 这类每个容器用 `command` 只跑一个二进制的部署没有
supervisor。换用这些镜像（包括叠在它们上面的增量镜像）之前，先在 compose 的每个
服务上加 `healthcheck: disable: true`，见下文「DEP-08 单容器静态发现候选」一节末尾的健康检查说明。

**构建时务必给磁盘设熔断**，别指望构建自己会礼貌退出：

```bash
# 低于 1.5G 就杀掉构建，保住正在跑的服务
while pgrep -f 'docker build' >/dev/null; do
  [ "$(df -BM / | awk 'NR==2{gsub("M","",$4); print $4}')" -lt 1500 ] && \
    { pkill -f 'docker build'; docker builder prune -f; break; }
  sleep 60
done
```

### 直接构建运行时镜像

`release/Dockerfile` 从源码编译出一体化运行时镜像（上下文必须取工作区根，
各仓是同级 path 依赖）。它接受三个参数，都是为"构建机在国内 / 内存小"准备的：

```bash
docker build \
  --build-arg APT_MIRROR=mirrors.aliyun.com \
  --build-arg CARGO_REGISTRY_MIRROR=https://mirrors.aliyun.com/crates.io-index/ \
  --build-arg CARGO_BUILD_JOBS=2 \
  -f flare-im-core-server/release/Dockerfile -t flare-im-core:dev .
```

⚠️ **改了源码却发现镜像里还是旧二进制**：builder 阶段可能整段命中缓存。
症状是构建日志**零 `Compiling` 行、`DONE 0.1s`**，两个 tag 的镜像 ID 不同
（只差 manifest）但**二进制完全相同**——于是"构建成功、已滚动、容器全 Up"
而线上跑的还是旧代码。强制重编：

```bash
docker build --no-cache-filter builder ...   # 只让 builder 跳过缓存，运行时层仍复用
```

验证二进制到底换没换，两个办法：

```bash
# 1) 对比 md5：两个 tag 相同就是没重编
docker run --rm --entrypoint sh <img> -c 'md5sum /usr/local/bin/<bin>'
# 2) 查特征字符串（只对新增/改动日志文案有效）
docker run --rm --entrypoint sh <img> -c "grep -ac '<日志文案>' /usr/local/bin/<bin>"
```

第二个办法**不能用 `strings`**——运行时镜像里没有这个命令，用它会全返回 0
而看起来"改动都不在"。而且要先拿一个**已知存在**的字符串验证方法本身，
否则分不清"改动没进去"和"检查方法坏了"。

纯逻辑改动（不新增字符串）只能靠**运行时行为**验证——
别停在"构建成功 + 容器 Up"，那不等于改动生效。

三个都不加时的实测症状（都不会明确告诉你缺了什么）：

| 缺哪个 | 症状 |
| --- | --- |
| `APT_MIRROR` | 卡在 apt 下载，十几分钟零进展 |
| `CARGO_REGISTRY_MIRROR` | 卡在 `Updating crates.io index`，反复 `spurious network error` |
| `CARGO_BUILD_JOBS` | 并发跟随核数；4 核 3.7G 机器上足以 OOM，而这台机器往往同时跑着整套服务 |

生成目录默认位于：

```bash
release/dist/flare-im-core-cloud-4c4g-YYYYMMDDHHMMSS
```

目录结构：

```text
bin/                         # 编译后的 release 二进制
config/                      # 运行时 TOML 配置
data/                        # 中间件数据目录
docker-compose.infra.yml     # 4C4G 轻量基础设施
logs/                        # Flare 进程日志
nats/nats.conf               # JetStream 轻量配置
proto/                       # grpcurl smoke 所需 proto
run/                         # pid 文件
scripts/                     # 启动、停止、状态、烟测脚本
sql/roles.sql, database.sql  # 管理员建角色和空库（随后装 TimescaleDB、运行 bin/flare-core-initialize）
.env.example                 # 环境变量模板
```

发布包中的 `config/` 是内部运行时配置，打包时只包含最小运行集：`base.toml`、`hooks.core.toml`、`services/cloud-4c4g.toml` 和环境覆盖文件；不会把示例 hook、配置文档和开发说明复制到服务器包。

配置治理原则：

- 源码仓库的 `config/services/*.toml` 继续按服务拆分，方便开发和代码所有权维护。
- 发布包生成时合并为 `config/services/cloud-4c4g.toml`，避免服务器上出现一堆散配置。
- 运维入口只使用 `release/deploy.env` 和远端 `shared/.env`；TOML 视作运行时内部文件。
- 单机 4C4G 默认 `FLARE_CORE_MQ_DEFAULT_BACKEND=nats`，Kafka、Grafana、Loki、Tempo 不进入快速发布链路。

## 一键远程操作

### 推荐：env 驱动

把服务器信息写入 `release/deploy.env`：

```bash
cp release/deploy.env.example release/deploy.env
```

最小内容：

```bash
FLARE_DEPLOY_HOST=203.0.113.10
FLARE_DEPLOY_USER=root
FLARE_DEPLOY_PASSWORD=your-password
FLARE_DEPLOY_REMOTE_DIR=/opt/flare-im-core
FLARE_DEPLOY_SMOKE=1
```

之后常用命令可以简化为：

```bash
./release/flarectl.sh deploy
./release/flarectl.sh update
./release/flarectl.sh restart
./release/flarectl.sh status
./release/flarectl.sh logs
./release/flarectl.sh smoke
```

### 临时覆盖

不想落本地 env 文件时，也可以临时传参数：

```bash
./release/flarectl.sh deploy \
  --host 203.0.113.10 \
  --user root \
  --password 'your-password' \
  --smoke
```

更新/升级到新发布包：

```bash
./release/flarectl.sh update --host 203.0.113.10 --user root --password 'your-password' --smoke
```

重启：

```bash
./release/flarectl.sh restart --host 203.0.113.10 --user root --password 'your-password'
```

状态检查：

```bash
./release/flarectl.sh status --host 203.0.113.10 --user root --password 'your-password'
```

查看日志：

```bash
./release/flarectl.sh logs --host 203.0.113.10 --user root --password 'your-password'
```

停止 core 进程：

```bash
./release/flarectl.sh stop --host 203.0.113.10 --user root --password 'your-password'
```

密码也可以通过环境变量传入，避免进入 shell history：

```bash
export FLARE_DEPLOY_PASSWORD='your-password'
./release/flarectl.sh deploy --host 203.0.113.10 --user root --smoke
```

本机密码登录依赖 `sshpass`；不想安装 `sshpass` 时，用 `--identity-file ~/.ssh/id_ed25519` 或 SSH agent。

云服务器依赖：

- Linux x86_64，glibc 版本与构建机器兼容
- Docker + Docker Compose
- `grpcurl` 和 `psql` 用于 smoke 测试
- 建议 4G swap，避免首次启动和峰值抖动触发 OOM

## 服务器目录结构

`flarectl.sh` 默认使用 `/opt/flare-im-core`：

```text
/opt/flare-im-core/
  current -> releases/release-YYYYMMDDHHMMSS
  releases/
  shared/
    data/                  # 中间件持久化数据
    logs/                  # Flare 进程日志
    run/                   # pid 文件
    .env                   # 可选覆盖配置，默认不存在
```

每次 deploy/update 只新增一个 `releases/*` 并切换 `current`；`shared/data` 不会被覆盖。

默认不会把 `.env.example` 自动复制成 `.env`，避免示例 secret 被误用。没有 `.env` 时，启动脚本会在 `shared/data/.dev-token-secret` 自动生成本机 token secret。需要固定生产 secret 时，再手工创建 `/opt/flare-im-core/shared/.env`。

## 服务器本地启动

如果已经在服务器上，可以进入当前版本本地操作：

```bash
cd /opt/flare-im-core/current
./scripts/start.sh
```

postgres 容器只建空库，不建表，也不再每次启动跑补丁。首次部署时由数据库管理员按 `sql/roles.sql`、
`sql/database.sql` 建 `core_initialize` / `core_runtime` 角色和空库，在新库里装 TimescaleDB，再以
`FLARE_CORE_INITIAL_DATABASE_URL`（`core_initialize` 登录，私下设置）和 `FLARE_CORE_INITIAL_DATABASE`
运行 `bin/flare-core-initialize`（详见源码仓 `initial/README.md`）。首发前没有升级：结构变化的库重建。

## 验证

```bash
./scripts/status.sh
./scripts/smoke.sh
```

`smoke.sh` 调用 `smoke_message_flow.sh`，只走对外 Edge 与 Core 自己的接口：用绑定隔离 `e2e-` 应用的应用凭据经 Core 签发两个一次性用户的接入令牌，再经 Core HTTP API 发送一条单聊消息，并验证：

- `/api/v1/messages/send` 返回成功及正的会话序号
- 收发双方经 `/api/v1/conversations` 回读到该会话
- PostgreSQL `messages` 有持久化记录，`message_write_ledger.write_state` 至少达到 `archive_persisted`（数据库容器内只读 SELECT）

因此只需要 Edge 与 Core，不需要任何业务服务；api-gateway 要配好绑定该应用的应用凭据。所需变量见 `.env.example` 与 `./scripts/smoke_message_flow.sh --help`。

也可以启动后自动跑 smoke：

```bash
./scripts/start.sh --smoke
```

## 停止

只停止 Flare Core 进程：

```bash
./scripts/stop.sh
```

停止 Flare Core 并关闭基础设施容器：

```bash
./scripts/stop.sh --infra
```

## 端口

基础设施默认只绑定 `127.0.0.1`：

- Consul: `28500`
- Redis: `26379`
- PostgreSQL: `25432`
- NATS: `24222`, monitoring `28222`
- RustFS: `29000`, console `29001`

Flare Core 进程监听本机服务端口：

- `50061`: signaling-online
- `50062`: signaling-route
- `50090`: conversation
- `50181`: message-orchestrator
- `50182`: message-ingest
- `50050`: api-gateway
- `60051`: access-gateway WebSocket
- `60060`: access-gateway gRPC
- `60081`: media
- `60083`: storage-reader
- `60084`: sync-orchestrator

生产公网暴露请只开放必要 gateway/API 端口，并用安全组限制来源。

### DEP-08 单容器静态发现候选（尚未验收）

`release/supervise-core.toml` 只在进程显式设置 `FLARE_CORE_REGISTRY_MODE=static`
时免除 Consul；它不会实现 DNS/SRV 发现。该清单固定 Access Gateway 的
WebSocket `60051`、QUIC `60052` 和 gRPC `60060`，以匹配 Core 内部的
GatewayRouter 静态目标。Signaling Gateway 的 Online 调用在这一模式下仅
回退同一 Core 容器的 `50061`。Online 在这一模式下由清单的 `environment_defaults`
把 `FLARE_CORE_SIGNALING_ONLINE_PUSH_PROXY_URL` 设成同一容器的 Push Proxy `http://127.0.0.1:50091`
（部署方设置的值优先，设空串即关闭），以 Cell 私钥 `FLARE_CORE_INTERNAL_CTX_PRIVATE_KEY`
签名上报网关失联设备的交接和踢线、设备被顶替、身份会话吊销时的推送绑定吊销；配了地址
而没有私钥时 Online 拒绝启动。configured 模式没有缺省地址，由部署方指定。

API Gateway 与 Admin Gateway 的下游 gRPC 路由缺省是 `discovery://`。static 模式
不做服务发现：`release/supervise-core.toml` 在 `FLARE_CORE_REGISTRY_MODE=static` 时用
`environment_defaults` 把两个网关的 `*_SERVICE_URL` 直接设成同一 Core 容器内的固定地址
（部署方设置的值优先），网关直接连接，不打回退 WARN。不经该清单启动、又没设
`*_SERVICE_URL` 时，网关对每个下游各打印一条 WARN
`service discovery failed, falling back to static gRPC URI`，然后改用
`*_STATIC_FALLBACK` 的缺省值，即同一张表里的地址。Admin Gateway 只连 media、
conversation、online、storage reader、push proxy 与可选的 capability 这 6 个下游（与
`AdminGrpcClients` 及清单里的 6 个缺省值一致），不连 Message Ingest 和 Orchestrator：

| 下游 | 固定 URI | 覆盖变量（`<P>` 为 `FLARE_CORE_API_GATEWAY` 或 `FLARE_CORE_ADMIN_GATEWAY`） |
| --- | --- | --- |
| media | `http://127.0.0.1:60081` | `<P>_GRPC_MEDIA_SERVICE_URL` |
| message-ingest（仅 API Gateway） | `http://127.0.0.1:50182` | `FLARE_CORE_API_GATEWAY_GRPC_MESSAGE_INGEST_SERVICE_URL` |
| message-orchestrator（仅 API Gateway） | `http://127.0.0.1:50181` | `FLARE_CORE_API_GATEWAY_GRPC_MESSAGE_ORCHESTRATOR_SERVICE_URL` |
| conversation | `http://127.0.0.1:50090` | `<P>_GRPC_CONVERSATION_SERVICE_URL` |
| signaling-online | `http://127.0.0.1:50061` | `<P>_GRPC_ONLINE_SERVICE_URL` |
| storage-reader | `http://127.0.0.1:60083` | `<P>_GRPC_STORAGE_READER_SERVICE_URL` |
| capability（仅 Admin Gateway，可选；URL 设为空串即关闭） | `http://127.0.0.1:50110` | `FLARE_CORE_ADMIN_GATEWAY_GRPC_CAPABILITY_SERVICE_URL` |
| push-proxy（API Gateway 始终直连） | `http://127.0.0.1:50091` | `FLARE_CORE_API_GATEWAY_GRPC_PUSH_PROXY_URL` |
| push-proxy（Admin Gateway，推送决策链） | `http://127.0.0.1:50091` | `FLARE_CORE_ADMIN_GATEWAY_GRPC_PUSH_PROXY_SERVICE_URL` |

`*_SERVICE_URL` 设为 `http://` 地址时网关直接连接（static URI override），不再
先尝试服务发现，也就没有这些 WARN；下游不在同一容器时，改成对应的私网地址。
`*_STATIC_FALLBACK` 只在 `discovery://` 解析失败时才用。supervisor 清单按前缀
`FLARE_CORE_API_GATEWAY_` / `FLARE_CORE_ADMIN_GATEWAY_` 把这些变量传给对应子进程。
flare-im-deploy 单机模板在 Core 的 Compose `environment` 里把 Admin Gateway 的 6 个
`FLARE_CORE_ADMIN_GATEWAY_GRPC_*_SERVICE_URL`（media、conversation、online、storage reader、
capability、push proxy）直接设成上表地址，preflight 核对它们。

启用业务 PreSend Hook 时（Core 不带业务 Hook，业务服务端自己的注册文件，如
`flare-im-server/deploy/core-hooks.toml`），其中的 `discovery://` 端点 **不能**用于该模式：Message Ingest 会在
连接 Redis/MQ 前拒绝启动。部署方必须提供已审核、指向业务 Hook 服务私网地址
的独立 Hook 配置文件，并把路径传给
`FLARE_CORE_MESSAGE_INGEST_HOOKS_CONFIG`。`flare-im-deploy/templates/compose/single/hooks.im.static.toml`
是保持原有 fail-closed 策略、仅将传输端点改为私网 `flare-im:50210` 的候选；
需只读挂载。不要通过禁用 Hook 来让健康检查变绿。
这只是 fail-fast/端口候选，尚无跨 Core/IM Server 的 Hook、Presence/Kick、
消息与 QUIC 端到端验收，也不能据此替换现有生产启动流程。

`release/Dockerfile` 自带的 `HEALTHCHECK` 是 `/usr/local/bin/flare-supervise health`
（间隔 10s、超时 3s、启动宽限 90s、重试 3 次，与单机 Compose 的 `core` 一致），
只对默认命令 `flare-core supervise` 成立：它读 supervisor 的健康 socket，
所有子进程都在跑、且声明了 `tcp_health` 的端口都能连上才算健康。用 `command`
只跑单个二进制的容器没有这个 socket，必须在 Compose 里关掉或换掉该检查
（`deploy/docker-compose.stack.yml` 已统一 `healthcheck: disable: true`）；
自己维护的单进程部署文件也要加，否则容器启动 90 秒后会显示 unhealthy。
`Dockerfile.partial` 不声明检查，增量镜像原样继承这一条，所以 118 这类单进程
部署在换用 `ca9c41a` 之后的完整镜像或其增量镜像之前，必须先在 compose 里给
每个服务关掉健康检查。
`python3 release/tests/test_runtime_image.py` 静态校验上述几处。
