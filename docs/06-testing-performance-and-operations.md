# 测试、性能与运维

本文说明 `flare-im-core` 的本地启动、测试矩阵、压测入口、性能读数和生产排障观测点。

## 本地依赖

`deploy/docker-compose.yml` 是公共最小中间件；再叠一个 MQ 变体文件拉起本地依赖：

| 服务 | 端口 | 用途 |
|------|------|------|
| Consul | `28500` | 服务注册发现。 |
| Dragonfly（服务名/连接串仍为 `redis`） | `26379` | WAL、ACK、presence、缓存、seq 高水位。RESP 兼容、多核 shard-per-thread；快照持久化（无 AOF），无 TTL 的 seq 键由 noeviction 保护。 |
| PostgreSQL / TimescaleDB | `25432` | 消息、事件、会话、媒体、ledger。 |
| NATS JetStream | `24222` / `28222` | 默认 MQ。 |
| Kafka | `29092` | 可选 MQ 后端，与 NATS 启动组合互斥。 |
| RustFS | `29000` / `29001` | S3 兼容对象存储。 |
| Prometheus | `29090` | 指标，可选观测栈。 |
| Grafana | `23000` | Dashboard，可选观测栈。 |
| Loki | `3100` | 日志，可选观测栈。 |
| Tempo | `3200` / `4317` / `4318` | Trace，可选观测栈。 |

启动：

```bash
cd flare-im-core-server/deploy
docker compose -f docker-compose.yml -f docker-compose.nats.yml up -d
```

启动 Core 服务：

```bash
cd flare-im-core
./scripts/start_server_core.sh
```

验证消息收发读链路（需要 Edge + Core + IM Server 全栈）：

```bash
SMOKE_BASE_URL=https://im.example.test SMOKE_CA_FILE=/path/to/edge-ca.pem \
SMOKE_TENANT_ID=e2e-0123456789abcdef0123 SMOKE_PG_CONTAINER=<postgres 容器名> \
./scripts/smoke_message_flow.sh
```

该烟测只走对外入口：经 Edge 用 IM Server 公共 API 在隔离 `e2e-` 租户建立两名互为好友的新用户，用 IM Server 登录返回的 IM 令牌调用 `/api/v1/messages/send` 发送、经 `/api/v1/conversations` 回读，再在数据库容器内以只读事务核对 `messages` 与 `message_write_ledger` 至少收敛到 `archive_persisted`。直连 gRPC 的旧模式已删除（Ingest 只接受 Cell 内签名的身份上下文）；参数见 `--help`。

接入业务系统 Hook：

```bash
# 先启动业务系统 gRPC Hook 服务，并确保它已注册到服务发现或有固定 endpoint。
# 然后将 config/hooks.toml 指向业务系统 Hook 配置，再启动 Core。
./scripts/start_server.sh
```

## 核心服务启动顺序

建议顺序：

1. `flare-signaling-online`
2. `flare-signaling-route`
3. `flare-capability`
4. `flare-conversation`
5. `flare-message-ingest`
6. `flare-orchestrator`
7. `flare-storage-writer`
8. `flare-storage-reader`
9. `flare-push-server`
10. `flare-push-worker`
11. `flare-signaling-gateway`
12. `flare-api-gateway`
13. `flare-admin-gateway`

原因：

- online/route 为接入层提供路由和在线状态。
- message-ingest/orchestrator/storage/push 是消息主链；conversation 只承担会话边界与成员关系，不再作为消息发送入口。
- gateway 最后启动，避免代理到尚未注册的下游。

## 测试矩阵

| 测试类别 | 目标 | 示例 |
|----------|------|------|
| 单元测试 | 领域规则和 handler 小边界 | message profile、durability、WAL replay、gateway DTO。 |
| 集成测试 | 跨服务交互 | message flow、storage consistency、push delivery。 |
| 并发测试 | 多租户、多会话、高并发 | `tests/integration/concurrent_scenarios/*`。 |
| 错误场景 | 超时、网络、服务不可用、数据格式错误 | `tests/integration/error_scenarios/*`。 |
| 压力测试 | 高负载、长跑、资源限制 | `tests/integration/stress/*`。 |
| 性能测试 | 批处理、并发推送、消息发送 | `tests/performance/*`、`examples/perf_message_send.rs`。 |

常用命令：

```bash
cargo test --workspace
cargo test -p flare-orchestrator
cargo test -p flare-storage-writer
cargo test -p flare-im-core-service-kit --test startup_contract
python3 scripts/test_smoke_message_flow.py
./scripts/smoke_message_flow.sh --help
```

针对真实中间件的测试需要先启动 Docker Compose，并按测试说明准备环境变量。

### 依赖真实中间件的用例

需要真实 PostgreSQL、Redis 或第三方沙箱的用例统一这样写：

- 标 `#[ignore = "requires <变量> ..."]`。默认的 `cargo test` 把它们记为 ignored，测试汇总里看得见，不会记为 passed。
- 用 `-- --ignored` 显式运行时，所需变量必须已经设置；没设置或连不上就直接失败。不要写「打印 skip 后 return」，那样没跑的用例会被记为通过。
- 新增此类用例照此处理，并补进下表。

| 变量 | 需要的环境 | 用例 |
|------|------------|------|
| `FLARE_CORE_TENANT_TEST_DATABASE_URL` | 已用 `deploy/init.sql` 初始化的库（含 TimescaleDB） | `flare-capability` 的 `tenant_projection_pg`（2 条）、`capability_admin_pg` |
| `FLARE_CORE_CONVERSATION_TEST_DATABASE_URL` | 任意可建 schema 的一次性 PostgreSQL | `flare-conversation` 的 `conversation_admin_pg`、`conversation_history_purge_pg`（2 条） |
| `FLARE_CORE_CONVERSATION_TEST_REDIS_URL` | 一次性 Redis | `conversation_history_purge_pg` 的读侧缓存失效用例 |
| `FLARE_CORE_MEDIA_TEST_DATABASE_URL` | 一次性 PostgreSQL | `flare-media` lib 的 5 条 |
| `FLARE_CORE_STORAGE_TEST_DATABASE_URL` | 一次性 PostgreSQL；`operation_idempotency_pg` 需要已按 `migrations/`（`flare-migrate run`）或 `deploy/init.sql` 建好的库 | `flare-storage-writer` 的 `event_stream_redelivery_pg`、`operation_idempotency_pg` |
| `FLARE_CORE_REDIS_TEST_URL` | 一次性 Redis | `flare-im-core-ack` 的 `test_ack_status_management` |
| `FLARE_CORE_TEST_REDIS_URL` | 一次性 Redis | `flare-signaling-online` 的准入用例；`flare-im-core-seq` 的 `leased_allocator` 3 条（未设置时连本机 `redis://127.0.0.1/`，`sequence_allocator` 的 3 条固定连这个地址） |
| `FLARE_CORE_PUSH_WORKER_GETUI_APP_ID` / `_APP_KEY` / `_MASTER_SECRET` / `_SANDBOX_CID` | 个推沙箱凭据 | `flare-push-worker` 的 `getui_sandbox_push` |

示例（连接串从本机 0600 文件读入环境变量，不要写进命令历史）：

```bash
cargo test -p flare-conversation --test conversation_admin_pg -- --ignored
cargo test -p flare-media --lib -- --ignored
```

## 发布门禁矩阵（2026-06-30）

本节记录当前一期生产就绪门禁。发布前优先执行模块级命令，避免在仓库根目录做不可控的全量扫描或 clean install。

| 门禁 | 命令 | 通过标准 |
|------|------|----------|
| 协议主干 | `cd flare-proto && rtk cargo test`；`cd flare-grpc-proto && rtk cargo test` | proto 编译不回退。 |
| 服务端大群原语 | `cd flare-im-core && rtk cargo test -p flare-im-core-message-pipeline`；`rtk cargo test -p flare-orchestrator`；`rtk cargo test -p flare-push-server`；`rtk cargo test -p flare-im-arch-tests large_conversation` | 大群不物化全量收件人；push-only ping 不携带 inline message payload；recipient-less ping 走在线索引。 |
| 传输与 runtime | `cd flare-im-transport && rtk cargo test --all-features`；`cd flare-im-server-runtime && rtk cargo test --all-features` | heartbeat half-open、runtime shutdown、MQ backpressure 等回归保持通过。 |
| SDK 核心 | `cd flare-im-core-sdk && rtk cargo test`；`rtk cargo test --features storage-sqlite` | 可靠发送、SQLite 本地存储、sync lifecycle 不回退。 |
| SDK codegen | `cd flare-im-core-sdk && rtk cargo xtask codegen-check` | sdk-spec、native ABI、生成模板和平台包保持一致。 |
| 六端一期示例 | Android `assembleDebug`；Flutter `flutter analyze && flutter build apk --debug`；iOS `swift test` + simulator `xcodebuild`；Web typecheck/test/build/Playwright；Tauri typecheck/test/build/cargo check/tauri build；Uni typecheck/test | 一期客户端至少能构建、运行核心业务流，并暴露 SDK 事件/诊断。 |
| 插件基线 | `(cd flare-im-plugin-call/server && rtk cargo test)`；`(cd flare-im-plugin-call/sdk && rtk cargo test)` | 现有 SFU/server plugin 与 client plugin helper 不被 core/SDK 协议变更拖坏。 |

当前已验证的 live 端到端基线：

| 场景 | 结果 |
|------|------|
| 两人消息发送 | 20/20 sent，20/20 persisted ACK，20/20 received，0 lost，0 duplicate。 |
| 100 人大群，每人 1 条 | 100 persisted ACK，9900/9900 remote deliveries，0 lost，0 duplicate，p99 remote latency 9836.168 ms。 |
| 20 人群，每人 5 条 | 100 persisted ACK，1900/1900 remote deliveries，0 lost，0 duplicate，p99 remote latency 3337.454 ms。 |
| 协作态 | `typing_relay_e2e` 返回 `TYPING_AGGREGATE_OK`；`read_receipt_e2e` 返回 `READ_RECEIPT_OK`。 |

## 消息收发读链路烟测

Edge + Core + IM Server 全栈起来、并用 `flare-im-server/scripts/prepare_e2e_fixture.py` 建好隔离租户后执行（参数见 `./scripts/smoke_message_flow.sh --help`）。该脚本验证的是单条消息收发读链路，不是容量压测。它覆盖：

- 经 Edge 的 IM Server 注册、登录、加好友（满足 IM 档 PreSend 的好友判定）。
- 用 IM Server 登录返回的 IM 令牌经 Edge 调 Core `/api/v1/messages/send`，返回成功及正的会话序号。
- 收发双方经 Core `/api/v1/conversations` 回读到该会话且 `max_seq` 不低于发送序号。
- 数据库容器内只读 SELECT：`messages` 落库，`message_write_ledger.write_state` 至少达到 `archive_persisted`。
- 任何模式都不发送未签名的身份头，不接受默认租户 `0`；`scripts/test_smoke_message_flow.py` 以桩程序自检这些约束。
- `--mode grpc`（DEP-06）：经 `tools/flare-smoke-grpc` 直连 Message Ingest 发送，`x-flare-ctx` 由 Cell 内部签名私钥在进程内签名；回读与落库确认走只读数据库会话（Core 读接口只认未签名身份，不调用）；私钥与口令只从 600 文件读取，默认/弱口令拒绝。须在 compose 内网的一次性探针容器里运行，见 `scripts/README.md` 与 flare-im-deploy `tests/stack/grpc_smoke_probe.py`。

## 消息发送压测入口状态

当前仓库根目录是 virtual workspace，`examples/perf_message_send.rs` 尚未挂到具体 package 下，因此不能作为标准 `cargo run --example` 入口。正式压测入口落到 package 后，再恢复并固化对应命令。

环境变量：

| 变量 | 默认值 | 含义 |
|------|--------|------|
| `PERF_ENDPOINT` | `http://127.0.0.1:50182` | `flare-message-ingest` `MessageSendService` endpoint。 |
| `PERF_TOTAL` | `1000` | 发送总量。 |
| `PERF_CONCURRENCY` | `32` | 并发数。 |
| `PERF_PAIRS` | `64` | 用户对数量。 |
| `PERF_TENANT_ID` | `0` | 租户。 |
| `PERF_PAYLOAD_BYTES` | `64` | 文本 payload 大小。 |
| `PERF_METRICS_ENABLED` | `true` | 是否读取 Prometheus metrics。 |
| `PERF_STORAGE_WAIT_TIMEOUT_MS` | `10000` | 等待 storage metrics 收敛时间。 |
| `PERF_ORCHESTRATOR_METRICS_ENDPOINT` | `http://127.0.0.1:19180/metrics` | message ingest send metrics。 |
| `PERF_STORAGE_WRITER_METRICS_ENDPOINT` | `http://127.0.0.1:19182/metrics` | storage writer metrics。 |

这些变量记录旧压测入口的目标 contract。重新启用前，需要先把压测程序挂到具体 package，并把运行命令纳入测试或脚本契约。

## 当前性能报告

`../doc/message_send_performance_report_2026-06-06.md` 记录了一次本地 dev build 集成压测。该报告覆盖：

- `flare-message-ingest` `MessageSendService`
- Redis WAL
- NATS JetStream fanout
- `flare-storage-writer`
- PostgreSQL/TimescaleDB
- `flare-push-server`
- `flare-push-worker`

结果摘要：

| 场景 | Total | Success | Throughput | Avg | P95 | P99 | Storage loss observed |
|------|------:|--------:|-----------:|----:|----:|----:|----------------------:|
| Smoke 64B | 10 | 10 | 147.42 ACK/s | 21.920 ms | 25.186 ms | 25.186 ms | 0 |
| Single conversation 64B | 1000 | 1000 | 318.46 ACK/s | 98.411 ms | 178.856 ms | 288.940 ms | 0 |
| Multi conversation 64B | 3000 | 3000 | 179.45 ACK/s | 351.117 ms | 570.038 ms | 1348.198 ms | 0 |
| Multi conversation 1KB | 1000 | 1000 | 157.95 ACK/s | 396.724 ms | 1158.081 ms | 1339.489 ms | 0 |

解释：

- 这是本地开发构建，不是生产容量上限。
- 离线推送后端未配置，push worker 出现重投递噪声，影响尾延迟。
- durability 检查显示基线后 5100 条发送对应 5100 条消息和 5100 条 ledger，failed 为 0。

## 推荐压测分层

### 1. 写路径基线

只启动：

- conversation
- message-ingest
- orchestrator
- storage-writer
- PostgreSQL
- Redis
- JetStream/Kafka

目标：测量 WAL、MQ、storage writer 和 ledger，不受 push offline backend 影响。

### 2. 推送路径基线

启动：

- signaling gateway
- signaling online
- route
- push-server
- push-worker
- 在线客户端

目标：测量在线/离线投递、push ack、redelivery。

### 3. 端到端体验

启动全栈和 SDK 客户端。

目标：测量用户感知的 send ack、push 到达、sync 补齐、重连恢复。

## 可靠性校验

压测后至少检查：

```sql
SELECT count(*) FROM messages WHERE created_at >= '<baseline>';

SELECT write_state, count(*)
FROM message_write_ledger
WHERE updated_at >= '<baseline>'
GROUP BY write_state;
```

期望：

- 发送成功数和新增消息数一致，或有可解释的 deduplicated。
- `message_write_ledger.write_state = failed` 为 0。
- 没有长期停留的 non-ack ledger rows。
- WAL pending 不持续增长。
- MQ DLQ 没有新增不可恢复消息。

## 网关节点故障与摘流

- **网关 ID**：`FLARE_CORE_ACCESS_GATEWAY_ID`（或 `services.access_gateway.gateway_id`）是服务发现实例 ID、Online 会话里的
  `gateway_id` 与网关租约的键。`FLARE_CORE_ENV=production` 时缺失拒绝启动，取主机名或 Pod 名；其余环境缺省为
  `gateway-{主机名}-{WS 端口}`，重启不变。`FLARE_CORE_ACCESS_GATEWAY_REGION` / `FLARE_CORE_ACCESS_GATEWAY_ZONE` 写进服务发现实例元数据（Consul 为
  `Meta`）与租约。
- **租约**：网关每 5s 在 Online 会话所在的 Redis 写 `gw:lease:{gateway_id}`（TTL 15s）并登记 `gw:known`；Online
  的准入与断开脚本在同一事务里维护 `gw:conns:{gateway_id}`。没配 Online 会话 Redis（`FLARE_CORE_SIGNALING_ONLINE_REDIS_URL`
  或 `services.signaling_online.redis`）时不启用，行为与以前一致。
- **清扫**：signaling-online 持单例锁（`gw:sweeper:lock`）的实例每 5s 检查租约，缺失持续 6s 即按正常断开移除该
  网关的连接（presence 原因 `gateway_lost`），计入 `flare_online_sweeper_removed_total{gateway_id}`。网关宕机到
  在线状态正确不超过 30s；会话 TTL（600s）是第二道保险。网关重启时把上一个进程遗留的连接集合改名为
  `{gateway_id}#orphan-{启动串}` 交给清扫器。
- **推送**：push-worker 与网关间广播投递前查租约（本地缓存 2s），租约缺失的网关上的设备不再投递、不再 Nack 重投；
  Redis 读不到时照常投递。在清扫完成前的窗口里，这些设备不会改走离线推送（离线与否由 push-server 依据 Online
  在线状态决定）。配了 `FLARE_CORE_SIGNALING_ONLINE_PUSH_PROXY_URL` 时，清扫器对每个被清掉的会话上报一次 `gateway_lost`
  交接（提示本来就归推送的设备除外），push-server 按这段窗口里有新未读的会话补提示；没配则窗口里的消息只靠回到应用后同步。
- **就绪探针**：api-gateway 在业务端口、signaling-gateway 在指标端口提供 `GET /readyz`：启动完成且
  `FLARE_CORE_<SERVICE>_HEALTH_TARGETS` 声明的依赖可达才 200，收到停机信号即 503；signaling-gateway 的指标端口保持到长连接
  关完再停，负载均衡在排空期间探测到的是 503 而不是连接被拒。`/health` 仍只说明进程活着。
- **服务发现**：Consul 发现默认只返回健康检查通过的实例（`FLARE_CORE_CONSUL_PASSING_ONLY` 未设即 `true`，排查时可设
  `false`）。

## 观测指标

| 指标 | 说明 |
|------|------|
| `message_orchestrator_send_stage_duration_seconds` | 发送各阶段耗时。 |
| `message_orchestrator_send_total` | 按 durability/outcome 统计发送。 |
| `mq_process_ack_total` | MQ consumer ack/nack/term 结果。 |
| `mq_process_ack_duration_seconds` | MQ consumer ack/nack/term 耗时。 |
| storage writer persist latency | 存储写延迟。 |
| push online/offline backlog | 推送堆积。 |
| WAL pending count | 恢复压力。 |
| `message_write_ledger` | durable write 状态事实表。 |
| `flare_online_sweeper_removed_total` | 因所在网关租约缺失被清扫器移除的连接数（按 `gateway_id`）。 |

低基数要求：

- metrics label 不要使用 user_id、device_id、conversation_id、message_id。
- `tenant_id` 标签受 `config/base.toml` 的 `[metrics] tenant_labels` 控制：私有化默认开；云部署关闭，
  关闭后该标签统一为 `_all`，按租户的数据走用量流与 trace/log。
- trace/log 可以带 request_id、trace_id、message_id。

### 指标出口、日志与 trace

全部 16 个服务都暴露 `/metrics`，端口表以 `config/services/*.toml` 为准，`deploy/prometheus.yml` 与之一一对应
（`scripts/check_metrics_endpoint_served.sh` 校验端口唯一且都有抓取目标）：

| 端口 | 服务 | 配置位置 |
|------|------|----------|
| 19180 / 19181 / 19182 / 19186 | message-ingest / orchestrator / storage-writer / push-worker | 服务专属 `metrics_*` 字段 |
| 19183 | signaling-gateway | `ACCESS_GATEWAY_METRICS_*`，默认 19183 |
| 19187–19197 | api-gateway、admin-gateway、capability、conversation、media、push-proxy、push-server、signaling-online、signaling-route、storage-reader、sync-orchestrator | `[services.<name>.metrics]`，由共享运行时挂载 |

每个出口至少导出 `flare_service_info{service,version}` 与 `flare_service_start_time_seconds`。
全部 11 个 gRPC 服务进程在 tonic Server 上挂 `GrpcMetricsLayer`，导出黄金信号：
`grpc_server_handled_total{service,method,code}`（请求量与错误率）、`grpc_server_handling_seconds{service,method}`
（到响应头的耗时）、`grpc_server_in_flight_requests{service}`（饱和度）。返回 `Unimplemented` 的未知路径统一记为
`method="_unknown"`，不随客户端输入增长序列数；流式调用在响应头之后的错误记为 `Ok`，细节看 trace。
API/Admin 两个 HTTP 网关挂 `HttpMetricsLayer`：`http_server_requests_total{service,route,method,status}`、
`http_server_request_duration_seconds{service,route,method}`、`http_server_in_flight_requests{service}`。`route` 是路由模板
（如 `/api/v1/media/files/{file_id}`），未匹配的请求统一为 `_unmatched`，非标准方法归为 `OTHER`。
`/metrics` 同时合并 prometheus 默认注册表：server-core 的 `mq_process_ack_total{backend,operation,outcome}` 与
`mq_process_ack_duration_seconds`（`operation` 为 ack/nack/term，`term` 成功即消息已投进死信流），以及 Linux 上的
进程指标 `process_cpu_seconds_total`、`process_resident_memory_bytes`、`process_open_fds`/`process_max_fds`、
`process_threads`、`process_start_time_seconds`。

`deploy/grafana/provisioning/dashboards/flare-im/` 的五个面板与 `deploy/alert_rules.yml` 只引用上面这些源码中注册过的指标与标签，
由 `scripts/check_dashboard_metrics.sh`（`make check` / `make check-dashboard-metrics`，CI 同跑）校验；面板文件必须是
Grafana 文件 provisioning 格式（顶层即 dashboard，带唯一 `uid`）。Redis、PostgreSQL、NATS 的连接数与消费积压需要另接
exporter，目前不在面板和告警里。

- 日志格式：`FLARE_CORE_LOG_FORMAT=json`（或 `[logging] format = "json"`）输出一行一个 JSON 事件，字段平铺并带当前 span，
  不含 ANSI 转义；默认 `text`。写错格式名拒绝启动。
- Trace：设置 `OTEL_EXPORTER_OTLP_ENDPOINT`（gRPC，如 `http://otel-collector:4317`）即启用 OTLP exporter，
  服务名取 `OTEL_SERVICE_NAME`，未设时为可执行文件名。与 JSON 日志可同时开启。

## Dashboard 面板

上线前至少建立这些低基数面板，并把 p95/p99、错误率和队列深度做成同一时间窗口：

| 面板 | 核心图表 | 告警方向 |
|------|----------|----------|
| Gateway Connections | active connections、login failures、heartbeat timeout、reconnect rate | 半开连接增长、重连风暴、token 失败率突增。 |
| Send Command | send stage p50/p95/p99、durability outcome、idempotency replay、rate-limit rejection | ACK p99 抖动、重试回放异常、限流持续触发。 |
| Broker And DLQ | topic lag、consumer ack/nack/term、retry topic depth、DLQ growth | 主队列 lag 持续增长、DLQ 非零增长、retry age 超预算。 |
| Storage Writer/Reader | persist p95/p99、ledger state transition、query page latency、DB pool usage | persisted ACK 延迟、ledger failed、连接池耗尽。 |
| Push Path | online index read、recipient-less ping coalescing、push online/offline backlog、worker failures | 大群 ping 未合并、push lag、offline backend redelivery storm。 |
| Sync | cursor gap count、sync page latency、resync required、stale cursor rejection | seq gap 修复失败、sync lag 超预算。 |
| SDK | command error code、pending send age、event queue depth、local DB errors、connection state | 客户端 pending 堆积、事件桥断开、SQLite 错误。 |
| Plugin | capability unavailable、dispatch latency、plugin health、quota rejection | SFU/AI 等插件不可用、dispatch p99 或失败率突增。 |

## Chaos 演练

每个演练都要有明确的恢复标准：无已提交消息丢失、重复可去重、客户端最终通过 sync 收敛、DLQ 有可解释增长且可重放。

| 演练 | 方法 | 必须验证 |
|------|------|----------|
| Broker outage | 暂停 NATS/Kafka 或阻断 publish ACK。 | WAL/pending handoff 生效，send ACK durability 不虚报，恢复后 storage 收敛。 |
| Storage outage | 暂停 PostgreSQL 或耗尽连接池。 | storage writer retry/DLQ 生效，ledger 不进入错误成功态，客户端可见失败或等待语义明确。 |
| Redis/seq outage | 暂停 Redis 或 seq allocator 依赖。 | 发送被明确拒绝或进入可恢复路径，不产生重复 seq。 |
| Gateway crash | `kill -9` 一台 signaling-gateway。 | 30s 内该网关用户的 presence 转离线、`flare_online_sweeper_removed_total` 增长、`gw:known` 移除该网关；push-worker 不对它反复 Nack。 |
| Gateway reconnect storm | 让 1k+ SDK 客户端同时断线重连。 | heartbeat timeout、route refresh、auth retry 不放大 broker/storage 压力。 |
| Duplicate send retry | 固定 `clientMsgId` 重放同一发送。 | ingest 和 storage writer 均返回同一 durable outcome，不产生第二条消息。 |
| Out-of-order push | 人为延迟/重排 push events。 | SDK 通过 conversation seq 和 sync repair 收敛，UI 不显示不可去重重复消息。 |
| Token expiry during send/sync | 发送或 sync 过程中使 access token 过期。 | SDK 暴露结构化 auth error，刷新 token 后 pending send/sync 可恢复。 |
| Plugin unavailable | 关闭 SFU/plugin backend 或禁用 capability。 | `capability unavailable` 事件到达客户端，UI 展示 typed unavailable 状态而非静默失败。 |

## 排障手册

### 已收到 `BrokerAccepted`，但历史查不到

1. 查 `message_write_ledger` 是否存在该 `server_msg_id`。
2. 没有 ledger：查 `TOPIC_MESSAGE_MAIN` lag、WAL pending、orchestrator main consumer 日志。
3. 有 ledger 但 failed：查 storage writer、DB、event stream、DLQ。
4. storage persisted：查 storage reader 查询条件、tenant、conversation_id、seq。
5. 客户端未看到：查 sync cursor 和 push backlog。

### 消息重复

1. 检查业务方是否重试时换了 `client_msg_id`。
2. 检查 storage writer 幂等 key 是否启用。
3. 检查 WAL replay 是否重复投递但未被幂等收敛。
4. 检查客户端 UI 是否按 `server_msg_id`/`client_msg_id` 去重。

### 尾延迟高

1. 看 send stage metrics：是否卡在 Hook、conversation ensure、WAL、MQ publish。
2. 看 DB 连接池是否耗尽。
3. 看 push-worker 是否无 backend 导致 redelivery storm。
4. 看 MQ lag 和 ack wait/max deliver。
5. 看 Hook endpoint 超时和重试策略。

### 重要通知丢失

1. 检查是否使用 `NotificationContent.persistent = false`。
2. 如果是 false，这是临时通知，不承诺离线恢复。
3. 需要历史可查时改为 `persistent = true`。
4. 业务已有可靠通知中心时，可以保留 false，但客户端要从业务通知中心补齐。

### 客户端 pending send 卡住

1. 查 SDK diagnostics：pending send age、connection state、recent command failures。
2. 查服务端是否有对应 `client_msg_id` 的 ingest/storage 幂等记录。
3. 如果服务端已 persisted，客户端通过 sync repair 补齐并清理 pending。
4. 如果只有 WAL/broker accepted，等待 retry 或检查 DLQ；不要在客户端盲目生成新的 `clientMsgId`。
5. 如果是 auth/token 错误，先刷新 token，再重放 pending queue。

### 重放死信（DLQ）

`tools/flare-dlq-replay` 把导出的死信原样投回原 subject/topic（加 `x-flare-dlq-replayed` 等头），消费者按首投处理，
不会识别「这是重放」。重放前先按死信 subject 确认消费者对重复投递是否幂等。会话服务的两个死信：

| 死信 subject | 来源 | 重放是否幂等 |
|--------------|------|--------------|
| `flare.im.dlq.conversation-read-receipt` | 已读回执消费者；它同时订阅 `TOPIC_MESSAGE_EVENTS`（已读回执）与 `TOPIC_MESSAGE_CREATED`（消息本体） | 已读回执幂等（已读游标只前进）。**消息本体不幂等**：会话 `last_message_seq` 取较大值，重放无害；单聊与小群（成员数不超过 `FLARE_CORE_CONVERSATION_LARGE_CONVERSATION_PRECISE_UNREAD_THRESHOLD`，默认 500）里已读游标低于该 seq 的成员，持久化未读会再加 1 |
| `flare.im.dlq.conversation-ensure` | 会话确保事件 | 幂等：会话已存在时只补缺少的参与者 |

重放已读回执死信中的消息本体：

1. 每条只重放一次。进死信的消息（载荷解不开、没有可用租户，或约 135 s 的重投用完）最后一次处理没有计入未读，
   重放一次正好补上；同一份导出重放两次，或重放已经被别人重放成功的记录，就会重复累加。
2. 重放过的记录带 `x-flare-dlq-replayed=true`；再次进死信时先确认上次重放确实失败，再决定是否重放。
3. 多加的未读不会自行回落，直到该成员把会话读到最新一条（`mark_as_read` 到会话最大 seq 时未读归零）；在此之前
   会话列表的未读数多 1。超过上述阈值的大群不物化未读，不受影响。

为什么没有加幂等键：消息事件唯一可用的键是（租户，会话，seq）。用会话 `last_message_seq` 作守卫（seq 不大于它就不再
计未读）会在重投乱序时漏计——失败的消息经退避重投时，同会话后面的消息往往已经处理完，这正是重试与死信的路径。
正确的去重要按（租户，会话，seq）记下已计入未读的消息（新表或新列、迁移与清理），发送热路径上每条消息多一次写，
不是低成本改动，目前只按上面的规则人工控制重放。

Storage Writer 的事件流（`events` 表）以（租户，会话，seq）为键。操作事件在应用前先与同一位置上的已有行按下面的口径比较：
是同一个事件就整条跳过，是另一个事件就不应用、报冲突；只有两次投递同时处理时才会在写入时遇到已有行。消息事件不查，每次都写。
遇到已有行时，以下情况按重复接受并保留已有行：
类型号与载荷都相同；载荷解码后相同（同一事件每次编码时 map 字段的条目顺序可能不同）；已有行是修复前的 Writer 以领域枚举
判别值落的类型号（反应 11、置顶 12、取消置顶 13、标记 14、取消标记 15 等）而载荷相同；同一条消息（`server_id`、
`client_msg_id`、发送者、会话、序号与消息类型相同，内容解码后相同）只差 attributes 等元数据。后两种记 WARN
`event stream redelivery differs from the existing row`，已有的旧类型号不会因此纠正。其余情况是冲突：消息事件报
`event stream conflict`，重试后进 DLQ；操作事件报 `operation event conflict`（错误码 `CONFLICT`，不可重试），记 WARN
`operation event conflicts with another event at the same seq; not applied` 并计入
`storage_writer_persist_total{path="event",result="conflict"}`，不重投、直接进 DLQ（此前只按键查、不比内容，这样的操作
被静默跳过，只有 trace 日志）。这类死信重放也还是冲突，先查该会话的 seq 分配。

操作历史（`message_operation_history`）在写事件流之前追加，写事件流失败后的重投会再走一遍。Core 迁移 0009 起每行记操作事件的
会话与 seq（`conversation_id`、`seq` 两列），（租户，会话，seq，消息）上有部分唯一索引
`idx_message_operation_history_event_identity`，Writer 以 `ON CONFLICT DO NOTHING` 写入，重投不再多记。0009 须先于新的
Storage Writer 执行：新 Writer 写这两列，缺列时操作事件写入失败并重投。迁移前写入的行两列为 NULL、不受该索引约束，其中重投
多记的行原样保留（迁移不删数据）。同一事件的重复行 `operation_data` 相同（它是整个事件的编码，含会话 seq），`timestamp`
可能不同（事件没有 `created_at` 时取写入时刻）。需要清理时，先备份，在维护窗口内按下面两步查与删，每组只留 `id` 最小的一行：

```sql
-- 查：迁移 0009 之前写入、同一条消息上内容相同的多行
SELECT tenant_id, message_id, operation_type, count(*) AS rows, min(id) AS keep_id
FROM message_operation_history
WHERE seq IS NULL
GROUP BY tenant_id, message_id, operation_type, operation_data
HAVING count(*) > 1;

-- 删：每组只留 id 最小的一行
DELETE FROM message_operation_history h
USING (
    SELECT id, row_number() OVER (
        PARTITION BY tenant_id, message_id, operation_type, operation_data ORDER BY id
    ) AS n
    FROM message_operation_history
    WHERE seq IS NULL
) d
WHERE h.id = d.id AND d.n > 1;
```

这两步按 `operation_data` 逐字节分组。`operation_data` 是 `{"event_base64": …}`，即 Writer 每次投递时把事件用
prost 重新编码后的 base64；事件及其载荷里的 map 字段（如 `attributes`、`extensions`）每次编码的条目顺序可能
不同，同一事件的两次投递只差 map 的顺序时字节不同，不会被分到一组，会留下（不会误删不同的事件）。留下的只是多出的
操作历史行，不影响事件流（`events`）与反应、置顶等业务表。要找出这类重复只能先解码再比较内容，SQL 做不到，这里不提供。

迁移 0009 的唯一索引 `idx_message_operation_history_event_identity` 不带 `CONCURRENTLY`（迁移工具不允许，建索引与账本
同一事务提交，见 `tools/flare-migrate/README.md`）。普通 `CREATE INDEX` 持 `SHARE` 锁并扫描整张
`message_operation_history`（部分索引同样要扫完全表），锁一直持有到整批迁移提交：这段时间里对该表的写入（Writer 记
操作历史）全部等待，迁移工具的 `lock_timeout` 只管拿锁，扫描本身受 10 分钟的 `statement_timeout` 约束。历史表大时，
先在维护窗口之前手工预建，再照常执行迁移：

```sql
-- 1. 加两列：可空、无默认值，只改目录不重写表；ACCESS EXCLUSIVE 锁只持有片刻（设 lock_timeout，拿不到就稍后重试）。
SET lock_timeout = '5s';
ALTER TABLE message_operation_history
    ADD COLUMN IF NOT EXISTS conversation_id TEXT,
    ADD COLUMN IF NOT EXISTS seq BIGINT;

-- 2. 在线建索引：不能放在事务块里；只持 SHARE UPDATE EXCLUSIVE 锁，不挡写入，耗时约为普通建索引的两倍。
CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS idx_message_operation_history_event_identity
    ON message_operation_history(tenant_id, conversation_id, seq, message_id)
    WHERE seq IS NOT NULL;

-- 3. 确认索引有效：必须是 t。
SELECT indisvalid FROM pg_index
WHERE indexrelid = 'public.idx_message_operation_history_event_identity'::regclass;
```

第 3 步得到 `f`（建索引被取消或中途失败，留下了无效索引）时，先 `DROP INDEX CONCURRENTLY
public.idx_message_operation_history_event_identity;` 再重做第 2 步；无效索引在时迁移工具的结构预检按「schema mismatch」
拒绝执行。三步完成后执行迁移：0009 的 `ADD COLUMN IF NOT EXISTS` 与 `CREATE UNIQUE INDEX IF NOT EXISTS` 发现两列与
索引都在，只短暂拿锁、不再扫表，`COMMENT` 照常写入，账本记 0009 的原 checksum。0009 已经发布，文件内容不能为此改动
（checksum 校验的是文件的全部字节）。旧 Writer 不写这两列，预建之后照常运行。这一流程在真实 TimescaleDB 上由
`tools/flare-migrate/test_postgres.py` 的 `test_0009_after_an_online_concurrent_index_prebuild` 覆盖（含无效索引被拒、
删除重建后升级成功）。

### Kafka 后端的消费失败

Kafka 不是单机默认后端（默认 `nats`）。各消费者处理失败时的处置不同：

| 消费者 | NATS JetStream | Kafka |
|--------|----------------|-------|
| push-server | 按退避原生重投，用完进 `flare.im.dlq.push-server` | 没有重试发布器与 DLQ（`build_kafka_consumer_tasks` 不带失败发布器）：失败的记录不重试、不进 DLQ，后面的偏移一提交就跳过它 |
| 会话服务（已读回执、会话确保） | 按退避原生重投（12 次，1 s 起翻倍、封顶 15 s，合计约 135 s），用完或不可恢复时进上表的死信 | 同样没有：记一行 ERROR（`this backend cannot redeliver it and a later commit skips it`），不重试、不进 DLQ |
| orchestrator、storage-writer | 原生重投，用完进 DLQ | 走重试 topic（默认每次 5 s、3 次，约 15 s）后进 DLQ |

风险：在 Kafka 后端上，下游（PostgreSQL、Redis、推送通道）哪怕只短暂不可用，这段时间里 push-server 与会话服务
处理失败的记录就直接丢失，DLQ 里也没有，无法重放——实时推送丢失（客户端靠同步补齐消息），会话 `last_message_seq`、
成员未读与已读游标少推进一次，会话确保事件丢失时会话行可能缺失。生产使用 Kafka 前须先给这两个消费者接上重试
topic 与 DLQ（与 orchestrator、storage-writer 相同的 `ConsumerFailurePublishers`）。

### seq gap 或 timeline 不连续

1. 查客户端 gap 起点、conversation high-water mark 和本地 cursor。
2. 查 `flare-sync-orchestrator` 是否返回 stale/resync required。
3. 查 storage reader 对应 seq 范围是否可读。
4. 触发 sync repair 后，客户端应按 server seq 合并，而不是按 push 到达顺序插入。

### sync lag 持续增长

1. 分离读路径和推送路径：先确认 storage reader page latency。
2. 查 sync page size、cursor stale rejection、read model lag。
3. 查客户端 event queue depth 和本地 DB 写入延迟。
4. 对大群优先使用 pull/sync 补齐，不要恢复全量 push 收件人扩散。

### plugin outage

1. 查 capability registry 是否仍注册该 capability namespace。
2. 查 plugin health、dispatch latency、quota rejection 和 unavailable event。
3. 服务端插件不可用时返回 typed unavailable，不得吞成 generic error。
4. 客户端应降级 UI：禁用入口、展示重试/联系管理员，不阻塞核心消息收发。

### SDK native artifact mismatch

1. 查 `ffiContractVersion`：sdk-spec manifest、native ABI、生成平台常量必须一致。
2. Android 查 `jniLibs` ABI 是否覆盖目标架构；Flutter/Android/iOS 查 FFI artifact sync 脚本是否执行。
3. 运行平台最小编译门禁：Android `compileDebugKotlin`/`assembleDebug`、Flutter debug APK、iOS simulator build。
4. mismatch 不允许通过 metadata fallback 兼容，必须更新生成链或 native artifact。

## 生产前检查清单

- Rust release build 可用，未因未使用的 MQ 后端依赖阻断。
- 按机器规格核对容器内存预算：`scripts/check_memory_budget.sh` 校验现状（每容器都设 `mem_limit`、上限之和不超过物理内存），`scripts/plan_mem_budget.py` 按物理内存/核数计算最优 `mem_limit` 与 PostgreSQL 内存参数（`shared_buffers`、`effective_cache_size`、`work_mem`、`maintenance_work_mem` 等），结果经 `.env` 覆盖 `release/docker-compose.infra.yml` 默认值。
- PostgreSQL 总连接池小于 `max_connections`，并为每个服务设置明确 pool size。
- JetStream/Kafka durable、retry、DLQ 配置确认。
- `flare-dlq-replay` dry-run 与受控重放演练通过，DLQ replay headers 可在链路追踪中检索；运维知道会话服务已读回执死信里的消息本体重放不幂等（见「重放死信（DLQ）」）。
- 使用 Kafka 后端时，push-server 与会话服务的消费者已接上重试 topic 与 DLQ（见「Kafka 后端的消费失败」）。
- offline push backend 已配置，或 push-worker 对不可投递任务有 park/DLQ 策略。`FLARE_CORE_ENV=production` 时 `FLARE_CORE_PUSH_WORKER_OFFLINE_DELIVERY_BACKEND` 必须显式设置（没有移动端就写 `disabled`），凭据文件是 `flare.mobile-push-applications/v2`。
- 设备推送绑定登记表：Push Proxy、Push Server、Push Worker 的 `*_DEVICE_TOKEN_REDIS_URL` 与 `*_DEVICE_TOKEN_KEY_PREFIX` 指向同一实例，且 Push Server 能连上它（三者缺省都取 `[redis.push]` profile）。两个 `*_BINDING_INACTIVE_DAYS` 一致。
- Online 配了 `FLARE_CORE_SIGNALING_ONLINE_PUSH_PROXY_URL` 并拿到 `FLARE_CORE_INTERNAL_CTX_PRIVATE_KEY`，网关失联的设备才会交接给推送、踢线才会吊销推送绑定；Push Server 带签名读会话服务的 `ConversationInternalReadService`。
- APNs 凭据的 `topics` 列全客户端登记的包名（平台控制台的应用 APNs 凭据里填）；华为、荣耀、小米、OPPO、vivo 的即时通讯类目已获批，并写进个推凭据的 `android_vendor`。
- `FLARE_CORE_MESSAGE_ORCHESTRATOR_INLINE_MESSAGE_PUSH_ENABLED` 泄压阀在预发验证过：关闭 inline 后客户端可通过 sync 收敛。
- Push Server `online_status_backend=redis` 与 `grpc` fallback 均完成连通性验证。
- Push Server `event_ping_coalesce_window_ms` 在预发压测验证过：10 万人大群连发消息不会按消息数重复分页扫描成员，trailing ping 携带最高 conversation seq。
- 主链业务 Hook 使用 gRPC transport，并有短超时、熔断和明确 error policy。
- 业务系统到 Core 的高频服务间调用使用 typed gRPC，HTTP/OpenAPI 只作为外部、管理或低频 facade。
- message write ledger、MQ lag、DLQ、WAL pending、send stage metrics 接入 Dashboard。
- Admin Gateway 查询接口有分页、limit、时间范围和审计。
- 压测分离写路径和推送路径，端到端压测不替代分层基线。
- 大群压测必须单独验证 recipient-less ping、Push Server pre-pagination coalescing、pull rate-limit、热缓存命中率和大群未读近似策略。

## 建议后续优化

- 为不同服务设置独立 PostgreSQL pool profile。
- 将 offline push 未配置场景改为 bounded parking 或 DLQ，避免重投递风暴影响主链压测。
- 为 JetStream 和 Kafka 分别建立 CI profile，避免默认编译未使用后端阻塞 release。
- 缓存或批量化高频单聊 conversation ensure。
- 增加 storage persist、ledger transition、push redelivery 的一等 Prometheus 指标。
