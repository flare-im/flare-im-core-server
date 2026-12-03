# Flare Capability

[English](README.md) · 中文

Flare IM **能力服务**：**Hook 控制面**（配置、校验、统计和保留期；Hook 在 Message Ingest 里运行）+ **能力扩展子系统**（固定服务骨架：`domain/` 下是 `aggregate/`（Hook 模型、`capability`、`hook_integration`、`plugin`）、`write_repo/`、`read_repo.rs`、`ports/`；`application/` 下是 `commands/`、`queries/`、`handlers/{command,query}/`；`infrastructure/` 下是 `postgres_write/`、`postgres_read/`、`adapters/`（其中 `adapters/capability` 按 **`registration` / `dispatch`** 分包）；`interface/` 下是 `grpc/`、`consumer/`）。进程装配入口为 **`bootstrap`**（`config` / **`wire`**；`main.rs` 只调 `bootstrap::run()`）。

## 核心职责

- **Hook 控制面**：写入并校验 `hook_configs`，提供 `hook_executions` 的统计和查询，按保留期清理。见 [Hook 控制面](#hook-控制面)。
- **能力扩展**：通过 `CapabilityExtensionRegistry` 聚合 Resolver；插件是托管插件：部署在插件注册表里，由应用的插件投影授权。核心不认识任何具体插件：通话、投票等都是建立在业务中立宿主能力上的插件。能力目录、授权与命令分发经 **`flare.capability.v1.CapabilityService` gRPC** 与本进程 Hook 端口同服暴露；外部 HTTP 由接入网关转发至该 gRPC（无旧版 plugin 宿主与 outbox）

### 配置（能力扩展）

`config/services/flare-capability.toml` 的 `[services.capability]`；单个值用
`FLARE_CORE__SERVICES__CAPABILITY__<路径>` 覆盖（如 `FLARE_CORE__SERVICES__CAPABILITY__PLUGIN__REALTIME_PUSH_URL`）。

| 配置 | 说明 |
|------|------|
| `plugin.realtime_push_url` | 宿主能力 `im.realtime.deliver` 用的 Push Proxy `PushService`（`http(s)://` 或 `discovery://`）：插件向会话成员在线连接投递的非持久实时包（未配置时投递回不可用） |
| `plugin.resource_authorities` | 按命名空间登记的业务资源权威方，`<命名空间>=<http(s) gRPC 地址>`，逗号分隔（如 `im.group=http://group:50061`）。Core 自己不提供的插件宿主能力（如 `im.group.member.read`）就是业务资源读取：Core 校验授权和声明它的操作，以成员身份读取绑定会话，再按包含该 id 的最长命名空间找到权威方，调用其 `PluginResourceBackendService.Call`，载荷为 `{conversationId, conversationType, channelId, params}`，原样返回它的 JSON 对象。命名空间不得包含 Core 能力，也不得在 `flare` 之下；未配置时一切业务资源读取都被拒绝 |
| `notice_redis` / `notice_namespace` | 应用通知频道 `{namespace}:notice` 所在的 Redis 资源（提交值 `token_store`，namespace `flare:token`；不配则不发通知）；插件授权投影的新版本提交后，Capability 在此发布 `{"appId","kind":"plugin.catalog.changed","version"}`，网关转告该应用的连接 |

### 能力 gRPC（`CapabilityService`）

与 `config/base.toml` 中 `port`（默认 **50051**）一致；客户端使用 `flare-grpc-proto` 生成的 `CapabilityServiceClient`。主要 RPC：`ListCapabilities`、`Dispatch`、`SetAppCapabilitySwitch`。`Dispatch` 的 `payload_json` 为 JSON 字符串，例如 `example.poll.vote`：

```json
{ "codec": "VP8" }
```

进程配置 **`database_url`** 时，`CapabilityService` 的授权/应用开关走 **`PostgresCapabilityPolicy`**，与 Hook 配置共用连接池；Hook 与 capability 表均在唯一初始模型 **`initial/schema.sql`** 的「Hook 引擎 + Capability 策略」节（`hook_configs`、`hook_executions`、`capability_user_grants`、`capability_app_switches`、`capability_service_settings`、`capability_audit_log` 等），由 `flare-core-initialize` 建库。若报错 `relation "capability_service_settings" does not exist`，说明 **flare-capability 当前连接的那套 PostgreSQL** 里没有该表：常见原因是 **脚本跑在别的实例/库**（例如编排器用 `5432`，独立进程 **`flare-capability` 连 `services.capability.postgres` 指定的资源（`resources.postgres.capability`，URL 来自 `FLARE_CORE_POSTGRES_URL`）**，`--print-config` 可查，见 `bootstrap/config.rs`）。启动时会打 `flare_capability::db` 日志（脱敏后的 `host:port/dbname`），请与 `flare-core-initialize` 初始化的库对齐。未配置数据库时使用 **`InMemoryCapabilityGrants`** 并注入开发用示例授权。

### 插件部署

部署由运维登记到 Core 的插件注册表（`/platform/plugin-registry/**`），进程不自己登记。`ListRegisteredPlugins` 读应用的授权快照，只用于诊断。

### 插件服务调用（`plugin.service.dispatch`）

插件部署经资源桥、凭自己的运行时凭据（`x-flare-plugin-runtime`）调用另一个已安装插件提供的服务。Core 按本地投影、应用操作开关和共享请求预算准入；校验服务票据并转发调用的路由器在 `flare-im-plugin-host` 里，不属于这个开源工作区。所以这里编出的 `flare-capability` 对所有服务调用都按被拒的资源请求拒绝（配置了插件运行时公钥时，启动日志会说明）。

发布镜像、开发脚本和插件实验台改编 `with-plugin-host/`：一个链接路由器的独立 Cargo 工作区，产出同名的 `flare-capability`（`cargo build --manifest-path flare-capability/with-plugin-host/Cargo.toml`）。检出了 `../flare-im-plugin-sdk` 时 `scripts/start_server.sh` 自动这样编；`FLARE_CAPABILITY_PLUGIN_HOST=0` 保持开源版，`=1` 要求必须带路由器。

### `ExtensionPlugin` 的身份

`ExtensionPlugin` 路由器（`flare.capability.v1.ExtensionPluginService/Call`）挂在允许匿名准入的签名上下文层后面。验过的 `x-flare-ctx` 是唯一身份：`GenericRequest.metadata`、`x-app-id`、`x-user-id` 等调用方元数据一概不读。

- `flare.capability.v1.health_check` 是唯一不带上下文也回答的 operation；带了无效上下文时它同样回 `UNAUTHENTICATED`。
- 其余 operation 需要签名的 `User`、`Service` 或 `AppAdmin` 上下文，没有则 `UNAUTHENTICATED`。`Staff`、`System`、`Guest` 上下文，以及应用为空、`*` 或带首尾空白的上下文，回 `PERMISSION_DENIED`。员工只经 Admin Gateway 进 Core。
- handler 拿到的是验过的上下文，应用、用户、actor、请求号与追踪号都来自签名。`flare.media.v1.list_plugin_routes` 只列签名应用的插件；请求体里的 `app_id` 必须为空或等于该应用。
- 没有 Cell 公钥集（`FLARE_CORE_INTERNAL_CTX_PUBLIC_KEYS` / `FLARE_CORE_INTERNAL_CTX_PUBLIC_KEY`）时路由器不挂该层，只回答健康检查，其余调用一律 `UNAUTHENTICATED`。

## Hook 控制面

Hook 在 Message Ingest 里运行：`flare-im-core-hooks` 是唯一的运行时，调用链、适配器、熔断、时限和执行记录
都在那里。本服务是控制面，不执行 Hook，所以 Capability 故障不影响发送。

配置在 `hook_configs` 表（结构见 `initial/schema.sql`）。`app_id` 有值的行属于这个应用，为空的行是平台
Hook。部署文件里的 Hook 不在这里，Message Ingest 把只读摘要写到 `hook_deployment_summary`。

`CapabilityService.Administer` 提供 `flare.extension.v1.hook_config.*`：`create`、`get`、`list`、`update`、
`delete`、`set_status`、`get_statistics`、`query_executions`。每次写入在同一事务里递增
`hook_config_versions` 里这个范围的版本，写入在咨询锁下串行，版本号按提交顺序递增；Message Ingest 约
每秒查一次，只重载变了的范围。

### Hook 配置项（`HookConfigItem`）

| 字段 | 含义 |
|---|---|
| `name` | 在应用和类型内唯一；平台和部署 Hook 的名字保留 |
| `description` | 可选说明 |
| `enabled` | 停用后不再调用 |
| `order` | 同一来源内的先后，0 到 1000，小的先执行 |
| `timeout_ms` | 1 到 30000；运行时再按总时限剩余截断 |
| `require_success` | 必需（管理面字段叫 `required`）：目标失败时回可重试的 503；否则跳过这一步 |
| `selector` | `apps`、`conversation_types`、`message_types`，空表示全部 |
| `transport` | gRPC（`endpoint` 或 `service_name`）或 Webhook（`endpoint`、`secret`、`headers`） |
| `metadata` | 原样传给 Hook |

签名密钥、Webhook 头的取值和 gRPC metadata 的取值只写不读，见
[Hook 插件合同](../docs/HOOK-PLUGIN-CONTRACT.md)。

## 执行证据

Message Ingest 批量写 `hook_executions`。这里负责：

- `hook_config.get_statistics`：按 `sample_weight` 加权的执行次数，真正发出调用的平均与 P99 耗时，熔断
  次数，按错误码的失败数。
- `hook_config.query_executions`：从新到旧，按时间范围、消息号和是否成功过滤。
- 保留期清理：分批删除最旧的行。

| 配置（`services.capability.`） | 覆盖变量 | 默认 | 范围 |
|---|---|---|---|
| `hook_executions.retention_enabled` | `FLARE_CORE__SERVICES__CAPABILITY__HOOK_EXECUTIONS__RETENTION_ENABLED` | `true` | |
| `hook_executions.retention_days` | `…__RETENTION_DAYS` | 7 | 1 到 90 |
| `hook_executions.retention_sweep_secs` | `…__RETENTION_SWEEP_SECS` | 600 | 10 到 86400 |
| `hook_executions.retention_delete_batch` | `…__RETENTION_DELETE_BATCH` | 5000 | 100 到 100000 |

采样、缓冲和熔断的参数归 Message Ingest：`config/services/flare-message-ingest.toml` 的
`[services.message_ingest.hook_executions]`、`[services.message_ingest.hook_circuit]`（覆盖变量
`FLARE_CORE__SERVICES__MESSAGE_INGEST__HOOK_EXECUTIONS__*`、`…__HOOK_CIRCUIT__*`）。越界值是启动错误。

## 参考文档

- [Hook 与插件扩展性设计](../docs/HOOK_PLUGIN_EXTENSIBILITY_DESIGN.md)
