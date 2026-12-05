# 为 Core 自建管理界面

[English](./MANAGEMENT-INTEGRATION.md) · **中文**

你的后端认证员工身份、逐操作授权，并记录操作者与原因。员工操作经 `flare-admin-gateway` 调用。应用开通与令牌验签公钥发布由独立工作负载经 gRPC 调用 Capability。两个入口均部署在受信网络中，携带凭据的请求用 TLS 保护。

## 1. 登记员工签发方

生成专用 Ed25519 密钥对。私钥保留在签发后端，网关仅挂载公钥 PEM。以下示例从仓库根目录执行。

```bash
umask 077
keys=$(mktemp -d)
openssl genpkey -algorithm Ed25519 -out "$keys/staff.pem"
openssl pkey -in "$keys/staff.pem" -pubout -out "$keys/staff.pub.pem"
```

在[管理网关](../config/services/flare-admin-gateway.toml)的部署配置中添加下列条目。将 `/absolute/path` 改成挂载目录。覆盖数组时一并保留仍需使用的登记项。

```toml
[[services.admin_gateway.issuers]]
kid = "sample-staff-1"
public_key = "file:/absolute/path/staff.pub.pem"
permission_prefixes = ["core:gateway:read"]
apps = ["sample-app"]
deployment_scope = false
```

`kid` 选择一把已登记的公钥。密钥与编号都必须唯一。权限前缀按字面匹配，例如 `core:gateway:`。`apps` 可列出应用 ID，或只填 `['*']`。仅需执行部署级操作的签发方可启用 `deployment_scope = true`。

轮换时，以新 `kid` 登记新公钥及对应授权，待所有网关实例加载后再切换签名。此前签发的上下文到期后，移除旧条目并再次发布配置。最后一份旧签名的有效期至多 60 秒。密钥泄露时立即移除旧条目并发布配置。网关在启动时读取注册表。

## 2. 按实际路由授权

从管理网关获取 `/api-doc/openapi.json`，读取当前部署的目录。每项来自一条 `flare.gateway.v1.route` 暴露声明，绑定一个受众和一个 HTTP 路由。使用该项的 `x-audience`、`x-permission`、`x-scope`、`x-audit-reason-required` 和 `x-idempotency-required`。`GET /api/v1/admin/gateway/routes` 返回已挂载的员工路由及描述集摘要，可用于核对部署版本。

- `staff` 使用员工权限码。先用路径绑定字段解析权限码占位符，再按具体权限码检查操作者授权。`service` 检查 API Key scope，`user` 的路由权限码为空。
- `app` 要求填写具体 `app_id`，且与操作者获准访问的应用及路由声明的应用选择字段一致。`deployment` 要求签名里的 `app_id` 为空、无 `tenant_id`，并且签发方有部署级授权。部署级路由可将目标应用作为操作参数。
- 路由要求审计原因时，将校验后的文本签入 `reason`。路由要求 `Idempotency-Key` 时，重试同一命令沿用同一键，由所属服务保存命令回执。

## 3. 签发并发送员工上下文

将紧凑格式 JWT 放在单个 `x-flare-ctx` 请求头中。用 Ed25519（`alg: EdDSA`）签名，并在受保护的 JWT 头写入已经登记的 `kid`。[示例签发方](../flare-admin-gateway/examples/staff_issuer.rs)调用 runtime 的 `SignedContextSigner::sign_http`。

| 声明 | 取值 |
| --- | --- |
| `iss`、`aud`、`token_use` | 分别为 `flare-internal`、`flare-core-management`、`staff_http_context`。 |
| `sub`、`actor_type`、`actor_id`、`roles` | `actor_type` 为 `staff`，`sub` 等于已认证的 `actor_id`，`roles` 为数组，可为空。 |
| `app_id`、`permission`、`request_id` | 绑定应用作用域、解析后的确切权限码和请求关联 ID。 |
| `http_method`、`http_path` | 签入大写 HTTP 方法和代理改写后 Core 实际收到的具体路径。去掉源、查询和片段。 |
| `iat`、`exp`、`jti` | 前两项用 Unix 秒，有效期至多 60 秒，`jti` 用 UUID。各进程时钟保持同步。 |
| `reason`、`perm_version`、`trace_id` | 按路由要求填审计原因。可附带授权代次与追踪 ID。 |

管理网关核对签名、用途、受众、有效期、HTTP 目标及签发方授权，再按描述集选择 RPC，将解析后的权限码写入新签名的内部上下文。在网关配置独立的 `rpc_signing_key`，并在下游服务的内部公钥集中以 `admin-gateway` 登记该公钥。runtime 的 tonic 验证层（`RpcContextLayer`）复核签名、公钥、用途和受众，再按实际 RPC 的暴露声明及请求字段复核权限、应用范围和审计要求。参见 [Core 接线](../crates/flare-im-core-service-kit/src/staff_context.rs)。

登记示例签发方后，在本机对网关执行应用级身份自检。应答内容来自复验后的操作者、应用、权限和请求 ID。

```bash
RUSTC_WRAPPER= cargo run -q -p flare-admin-gateway --example staff_issuer -- \
  "file:$keys/staff.pem" sample-staff-1 sample-app |
  curl --fail --silent --show-error --header @- http://127.0.0.1:50051/api/v1/admin/auth/check |
  jq -e '.data | .actor_id == "sample-reader" and .app_id == "sample-app" and
    .permission == "core:gateway:read" and .request_id == "sample-request"'
```

## 4. 经 Capability 开通应用

分别生成工作负载和应用签名私钥。

```bash
openssl genpkey -algorithm Ed25519 -out "$keys/control.pem"
openssl genpkey -algorithm Ed25519 -out "$keys/app.pem"
openssl pkey -in "$keys/control.pem" -pubout -out "$keys/control.pub.pem"
```

将工作负载登记到 [Capability 配置](../config/services/flare-capability.toml)。

```toml
[[services.capability.control_issuers]]
issuer = "sample-control"
public_key = "file:/absolute/path/control.pub.pem"

[[services.capability.control_issuers.grants]]
subject = "sample-provisioner"
audience = "flare-core-projection"
operations = ["/flare.control.v1.AppProjectionService/UpsertApp"]
apps = ["sample-app"]
deployment_scope = false

[[services.capability.control_issuers.grants]]
subject = "sample-provisioner"
audience = "flare-core-application-token-publisher"
operations = ["/flare.control.v1.ApplicationTokenProjectionService/RegisterVerificationKey"]
apps = ["sample-app"]
deployment_scope = false
```

工作负载通过 `authorization: Bearer` 发送 Ed25519 票据，携带 `token_use=control`、已登记的主体、操作受众和目标 `app_id`，有效期至多 60 秒。`AppProjectionService.UpsertApp` 按单调递增版本投影期望状态，重放同一版本会返回当前版本。为每个应用指定唯一的版本所有者。`ApplicationTokenProjectionService.RegisterVerificationKey` 按应用、签发方和 `kid` 发布 32 字节原始 Ed25519 公钥及令牌的受众和用途。Core 网关经 Capability 的 Snapshot + Watch 观察到新公钥后，即可验签。

轮换应用令牌密钥时，先登记新 `kid`，保留双钥验签窗口，待用旧钥签发的令牌全部到期后，再调用 `RetireVerificationKey`。为执行退役的工作负载显式授权该 RPC。同一应用和签发方下的已登记密钥不可替换，已退役的 `kid` 不可复用。

Core 栈启动后，用 [CLI](../tools/flare-dev-app/src/main.rs) 投影启用状态的应用、登记验签公钥，并签发有效期五分钟的测试令牌。标准输出是令牌，标准错误输出 gRPC 回执。请为测试使用独立的开发应用和应用签名密钥。

```bash
RUSTC_WRAPPER= cargo run -q -p flare-dev-app -- http://127.0.0.1:50110 \
  sample-control sample-provisioner "file:$keys/control.pem" \
  sample-app 1 "file:$keys/app.pem" sample-app-1 sample-user > "$keys/access.jwt"
```

实栈验收需启用 `services.api_gateway.capability_dispatch`，并将 `services.api_gateway.application_tokens.signing_key` 设为网关订阅者的独立密钥引用。在 Capability 中登记该工作负载，使用签发方 `flare-core-token-reader`、主体 `flare-api-gateway`、受众 `flare-core-application-token-material`，授权 `/flare.control.v1.ApplicationTokenMaterialService/Snapshot` 和 `/flare.control.v1.ApplicationTokenMaterialService/Watch`，设置 `apps = ["*"]` 及 `deployment_scope = true`。保留现有订阅授权。验收使用 `curl` 和 `jq`，核对 Core API 拒绝匿名请求，且在公钥传播后接受新令牌并返回能力列表。

```bash
./scripts/smoke_dev_app.sh http://127.0.0.1:50050 http://127.0.0.1:50110 \
  sample-control sample-provisioner "file:$keys/control.pem" \
  sample-app 1 "file:$keys/app.pem" sample-app-1 sample-user
```

参见[验收脚本](../scripts/smoke_dev_app.sh)及介绍应用凭据交换、续期流程的[应用令牌契约](AUTH-TOKEN-ISSUANCE.zh-CN.md)。
