# Flare IM 通信核心层部署指南

> **版本**: 0.1.0
> **用途**: 提供中间件和服务的 Docker Compose 部署配置

---

## 概述

本目录只保留 Flare IM Core 本地开发/压测所需的中间件编排，覆盖注册发现、缓存、主存储、消息队列、对象存储和 Grafana 可观测性栈。数据库 schema 只有一个来源：根目录 `initial/` 的唯一初始模型（`schema.sql` + `seeds.sql`），由 `flare-core-initialize` 建库。

---

## 快速开始

两条路，按你要做的事选。

### A. 整套服务端跑起来（不需要 Rust 工具链）

```bash
cd flare-im-core
cp deploy/.env.example deploy/.env
# 至少填 FLARE_TOKEN_SECRET：openssl rand -base64 48 | tr -d '\n' | head -c 64
# 以及三项 Ed25519 密钥 FLARE_CORE_INTERNAL_CTX_SIGNING_KEY / FLARE_CORE_INTERNAL_CTX_PUBLIC_KEY /
# 按 config/README.md 为工作负载配置各接收方的签发方登记表

python3 deploy/compose.py --env-file deploy/.env \
  -f deploy/docker-compose.yml \
  -f deploy/docker-compose.nats.yml \
  -f deploy/docker-compose.stack.yml \
  -f deploy/docker-compose.build.yml up -d
```

四层各管一段，分开写是为了能单独用：

| 文件 | 管什么 | 什么时候去掉 |
|---|---|---|
| `docker-compose.yml` | 公共最小中间件（Consul / Dragonfly / PostgreSQL / RustFS） | 从不——它是底座 |
| `docker-compose.nats.yml` | NATS JetStream MQ 变体 | 选择 Kafka 时换成 `docker-compose.kafka.yml` |
| `docker-compose.kafka.yml` | Kafka MQ 变体和 topic 初始化 | 选择 NATS 时不用 |
| `docker-compose.observability.yml` | Loki / Prometheus / Tempo / Grafana | 不需要本地观测栈时 |
| `docker-compose.stack.yml` | 15 个 Flare 服务 | 只想起中间件、服务跑本机时 |
| `docker-compose.build.yml` | 本地构建镜像 | 有预构建镜像可拉时，改用 `FLARE_IMAGE=` |

NATS 和 Kafka 是运行时互斥的 MQ 后端：同一次启动只叠一个 MQ 文件。默认服务配置使用
NATS；使用 Kafka 时同时设置 `FLARE_CORE__PRODUCT__MQ__DEFAULT_BACKEND=kafka`。

首次本地构建约 10 分钟（编译整个 workspace），镜像约 450MB，装着全部 15 个二进制
——服务只差跑哪个二进制，拆 15 个镜像会让 registry 体积和版本偏斜翻倍。

**`FLARE_TOKEN_SECRET` 没有默认值，不填直接启动失败。** 发一个默认签名密钥等于发一个
漏洞：拿到它的人能伪造任意用户身份，而且完全没有症状——服务正常启动、登录正常、
日志干净。三项 Ed25519 密钥同理：缺任何一项，`docker compose` 直接拒绝启动。

### B. 只起中间件（服务跑在本机，开发用）

```bash
cd flare-im-core-server/deploy
docker compose -f docker-compose.yml -f docker-compose.nats.yml up -d
```

再按 `../scripts/start_server.sh` 起服务。这条需要 Rust 1.94.1+。

Kafka 版本：

```bash
cd flare-im-core-server/deploy
docker compose -f docker-compose.yml -f docker-compose.kafka.yml up -d
export FLARE_CORE__PRODUCT__MQ__DEFAULT_BACKEND=kafka
```

### 建库（A、B 都要做一次）

postgres 容器只建空的 `flare2`，不建表。首次启动后（或结构变了要重建时）在仓库根目录跑一次，
它会**删掉并重建**目标库：按 `initial/roles.sql`、`initial/database.sql` 建角色和库、装 TimescaleDB，
再运行 `flare-core-initialize` 建唯一初始模型。只用于一次性开发库：

```bash
FLARE_ALLOW_DEV_RESET=1 \
DATABASE_URL=postgres://flare:flare123@localhost:25432/postgres \
FLARE_CORE_INITIAL_DATABASE=flare2 \
FLARE_CORE_INITIAL_DATABASE_URL=postgres://core_initialize:<密码>@localhost:25432/flare2 \
FLARE_CORE_INITIALIZE_PASSWORD=<密码> FLARE_CORE_RUNTIME_PASSWORD=<密码> \
make dev-reset
```

`FLARE_CORE_INITIALIZE_BIN` 可指向已构建的 `flare-core-initialize`，不设则 `cargo run -p flare-core-initialize`。
初始模型不预置应用 `"0"`：应用要经控制面投影后才可用。本地开发在服务起来之后执行一次
`make dev-app`，它以开发平台私钥签一个投影工作者断言，经 Capability 的
`AppProjectionService.UpsertApp` 投影默认应用 `"0"`，和控制面投影应用走同一个入口：

```bash
FLARE_CORE_DEV_CONTROL_PRIVATE_KEY="$(cat <开发签发方私钥.pem>)" \
FLARE_CORE_DEV_CONTROL_ISSUER=local-control FLARE_CORE_DEV_CONTROL_SUBJECT=app-provisioner \
FLARE_CORE_DEV_CAPABILITY_URL=http://127.0.0.1:50110 \
make dev-app
```

公钥须登记到 Capability 的 `control_issuers`，并授权工作负载调用 `UpsertApp`。该命令只用于开发环境。

### 改账号密码

全部在 `deploy/.env`，不用动任何 yml。基础设施容器和 Flare 服务读的是同一批变量：

```bash
POSTGRES_USER / POSTGRES_PASSWORD / POSTGRES_DB
REDIS_PASSWORD          # 留空 = 不启用认证；设了则服务端一并要求认证
RUSTFS_ACCESS_KEY / RUSTFS_SECRET_KEY
GRAFANA_ADMIN_USER / GRAFANA_ADMIN_PASSWORD
```

`deploy/compose.py` 从 Compose 解析后的配置读取原始 Redis 密码，自动编码客户端 URI；Dragonfly 仍使用原始密码。整套服务的启动、配置检查和日志命令统一经此入口，参数与 `docker compose` 相同；显式设置的 `REDIS_URL` 保持优先。直接使用 Docker Compose 时必须提供已编码的 `REDIS_URL`。

多个 `--env-file` 按命令顺序叠加，后面的文件覆盖前面的文件；shell 环境变量仍优先于文件。

PostgreSQL 密码带 URL 保留字符时仍需显式提供编码后的 `DATABASE_URL`。

### 检查服务状态

```bash
cd flare-im-core-server/deploy
docker compose ps
curl -s http://localhost:28500/v1/agent/services | jq 'keys'   # 看注册了哪些服务
```

### 查看日志

```bash
docker compose logs -f postgres
python3 compose.py -f docker-compose.yml -f docker-compose.stack.yml logs -f api-gateway
```

## 包含的服务

### 1. Consul (服务注册 / 配置中心)

- **端口**: 28500 (HTTP/UI), 28600/udp (DNS)
- **用途**: 服务注册、发现和本地配置中心
- **访问**: http://localhost:28500
- **数据目录**: `./data/consul`

### 2. Dragonfly (KV / 缓存，服务名仍为 redis)

- **端口**: 26379
- **用途**: 缓存、在线状态、发送侧 WAL、ACK 状态、seq 高水位。默认后端为 Dragonfly（多核 shard-per-thread、RESP 线协议兼容），服务名与连接串保持 `redis`，各服务零改动；多核吃满，消除单线程 KV 中枢瓶颈。快照持久化（无 AOF），无 TTL 的 seq 键由 noeviction 保护。
- **访问**: redis://localhost:26379
- **数据目录**: `./data/redis`

### 3. PostgreSQL + TimescaleDB (时序数据库)

- **端口**: 25432
- **数据库**: flare2
- **用户**: flare
- **密码**: flare123
- **访问**: postgresql://flare:flare123@localhost:25432/flare2
- **数据目录**: `./data/postgres`
- **初始化**: postgres 容器只建空库；schema 由 `make dev-reset`（见下文「建库」）用 `flare-core-initialize` 创建
- **特性**:
  - TimescaleDB 扩展已启用
  - 消息表使用超表（Hypertable）按 `created_at` 分区
  - 支持消息、会话、媒体、Hook、Capability、ACK 审计等核心表

### 4. 消息队列（NATS JetStream 或 Apache Kafka）

> 二者按 compose 组合互斥启动；测试时在应用配置中切换 `mq.default_backend`
>（或设置 `FLARE_CORE__PRODUCT__MQ__DEFAULT_BACKEND=nats|kafka`）即可分别走 NATS / Kafka。

**NATS JetStream**

- **客户端端口**: 24222（映射容器内 4222）
- **监控 HTTP**: http://localhost:28222
- **数据目录**: `./data/nats`

**Apache Kafka**（KRaft，无 ZooKeeper）

- **宿主机 bootstrap**: `127.0.0.1:29092`（与仓库 `flare-im-core-server/config/base.toml` 中 `[kafka.*].brokers` 默认一致）
- **Compose 网络内**: `kafka:9092`（服务 `hostname` 为 `kafka`）
- **数据目录**: `./data/kafka`

### 5. RustFS (对象存储)

- **API端口**: 29000
- **控制台端口**: 29001
- **默认用户**: rustfsadmin
- **默认密码**: rustfsadmin
- **访问**:
  - API: http://localhost:29000
  - 控制台: http://localhost:29001
- **数据目录**: 命名卷 `rustfs-data`（不是 bind mount —— 容器内以 rustfs 用户运行，
  宿主机建的目录属于另一个 UID，Linux 上会直接 `Permission denied` 起不来）

### 6. Loki (日志聚合)

- **端口**: 3100
- **用途**: 日志聚合与查询（Grafana 数据源）
- **访问**: http://localhost:3100
- **数据目录**: `./data/loki`
- **配置**: `./loki-config.yml`（默认启用本地文件存储）

### 7. Prometheus (监控)

- **端口**: 29090
- **用途**: 指标收集和监控
- **访问**: http://localhost:29090
- **数据目录**: `./data/prometheus`

### 8. Grafana (可视化 & 告警)

- **端口**: 23000
- **用途**: 监控、日志、追踪统一可视化，以及告警管理
- **访问**: http://localhost:23000
- **默认用户**: admin / admin
- **数据目录**: `./data/grafana`

### 9. Tempo (分布式追踪)

- **端口**: 3200 (HTTP), 4317 (OTLP gRPC), 4318 (OTLP HTTP)
- **用途**: Trace 采集与查询
- **数据目录**: `./data/tempo`

---

## 配置说明

### 环境变量

可以通过环境变量配置各个服务：

```bash
# Redis
REDIS_PASSWORD=your_password

# PostgreSQL
POSTGRES_USER=flare
POSTGRES_PASSWORD=flare123
POSTGRES_DB=flare2

# RustFS
RUSTFS_ACCESS_KEY=rustfsadmin
RUSTFS_SECRET_KEY=rustfsadmin
```

### 存储配置

数据持久化存储在本地目录 `./data/` 下：

- `./data/consul`: Consul 数据
- `./data/redis`: Redis 数据
- `./data/postgres`: PostgreSQL 数据
- `./data/nats`: NATS JetStream 数据（配置文件是 `./nats.conf`，**不在 data/ 下** ——
  `/deploy/data/` 整个被 .gitignore 忽略，放进去等于全新检出时缺文件）
- `./data/kafka`: Kafka（KRaft）数据
- `./data/loki`: Loki 数据
- `./data/prometheus`: Prometheus 数据
- `./data/grafana`: Grafana 数据
- `./data/tempo`: Tempo 数据

>  **提示**: 首次启动前，建议创建数据目录：
> ```bash
> mkdir -p data/{consul,redis,postgres,nats,kafka,loki,prometheus,grafana,tempo}
> ```

---

## 使用示例

### 1. 启动服务

```bash
# 启动最小中间件 + NATS
docker compose -f docker-compose.yml -f docker-compose.nats.yml up -d

# 启动最小中间件 + Kafka
docker compose -f docker-compose.yml -f docker-compose.kafka.yml up -d

# 额外启动观测栈
docker compose -f docker-compose.yml -f docker-compose.observability.yml up -d

# 启动特定服务
docker compose up -d redis postgres
```

### 2. 停止服务

```bash
# 停止所有服务
docker compose down

# 停止并删除数据
docker compose down -v
```

### 3. 查看日志

```bash
# 查看所有日志
docker compose -f docker-compose.yml -f docker-compose.nats.yml logs -f

# 查看特定服务日志
docker compose -f docker-compose.yml -f docker-compose.nats.yml logs -f nats
docker compose -f docker-compose.yml -f docker-compose.kafka.yml logs -f kafka
```

### 5. 访问 RustFS 控制台

1. 打开浏览器访问 http://localhost:29001
2. 使用默认账号登录：rustfsadmin / rustfsadmin
3. 按需创建 bucket：flare-media

---

## 服务连接信息

### 开发环境连接

```toml
# Consul
consul_endpoint = "http://localhost:28500"

# Redis
redis_url = "redis://localhost:26379"

# PostgreSQL + TimescaleDB
postgres_url = "postgresql://flare:flare123@localhost:25432/flare2"
# TimescaleDB 扩展已自动启用，消息表已按 created_at 转换为超表（Hypertable）

# NATS JetStream（与 config/base.toml [jetstream.*] 一致）
# url = "nats://127.0.0.1:24222"

# Kafka（与 config/base.toml [kafka.*] 一致；mq.default_backend = "kafka" 时使用）
# brokers = ["127.0.0.1:29092"]

# RustFS / S3 compatible
s3_endpoint = "http://localhost:29000"
s3_access_key = "rustfsadmin"
s3_secret_key = "rustfsadmin"
s3_bucket = "flare-media"

# Loki
loki_url = "http://localhost:3100"

# Prometheus
prometheus_url = "http://localhost:29090"

# Grafana
grafana_url = "http://localhost:23000"
```

---

## 相关文档

- [测试、性能与运维](../docs/06-testing-performance-and-operations.md)
- [架构总览](../docs/01-architecture-overview.md)
- [第三方接入](../docs/04-third-party-integration.md)
- [TimescaleDB 使用指南](./TIMESCALEDB_GUIDE.md) - TimescaleDB 详细配置和使用

---

**文档维护**: Flare IM Architecture Team
**最后更新**: 2025-01-XX
**版本**: 0.1.0
