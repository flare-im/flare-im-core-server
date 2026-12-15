# 第三方接入与使用说明

第三方接入 Flare IM Core 时，先区分接入方是谁：终端 SDK、业务服务端、管理后台、内部服务还是扩展插件。不同入口的可靠性、权限和协议稳定性不同。

**推荐策略**：生产环境业务系统接入优先使用 gRPC PreSend Hook 和内部 typed gRPC 调用。HTTP/OpenAPI 主要用于外部三方、管理后台、低频后台任务和临时适配；不要把高 QPS 主链业务调用长期压在 HTTP facade 上。

## 接入模式

| 接入方 | 推荐入口 | 用途 | 说明 |
|--------|----------|------|------|
| 终端客户端 | `flare-signaling/gateway` + IM SDK | 实时收发、重连、ACK、sync | 推荐给 App/Web/Desktop。 |
| 业务服务端 | typed gRPC 优先，`flare-api-gateway` HTTP API 作为 facade | 服务端发消息、查会话、媒体、presence | 高频可信内网调用用 typed gRPC；外部、后台和低频任务用 HTTP/OpenAPI。 |
| 管理后台 | `flare-admin-gateway` Admin API | 审计、查询、导出、强制操作 | 需要 Admin token/scope 和审计原因。 |
| 内部可信服务 | 内部 typed gRPC | 高性能低开销调用 | 只在内网、mTLS/service token、版本受控时使用。 |
| 业务规则扩展 | gRPC Hook / Capability | 风控、权限、审核、RTC、机器人 | 主链 Hook 推荐 gRPC，避免 HTTP 序列化和连接管理放大尾延迟。 |
| 业务系统 | typed gRPC Bridge + gRPC Hook | 好友、群、成员、禁言、黑名单 | Core 消费校验结果和会话/成员同步结果。 |

## 推荐调用策略

| 场景 | 推荐协议 | 推荐服务/入口 | 说明 |
|------|----------|---------------|------|
| 高频服务端发消息、系统消息、业务事件 | typed gRPC | `MessageSendService` / `MessageEventService` / `MessageActionService` | 可信内网低开销调用，metadata 明确透传应用、用户和 trace。 |
| 好友、群、成员变更同步到 Core | typed gRPC | `ConversationManageService` / `MessageEventService.ExecuteEvent` | 业务系统 Bridge 推荐直接调用 typed gRPC。 |
| 发信前权限、风控、黑名单、禁言校验 | gRPC Hook | `PreSend` Hook | 主链门禁必须短超时、fail-fast，并通过服务发现或固定 endpoint 管理。 |
| 发送后审计、BI、送达分析 | MQ consumer | 消息主流事件 | 旁路能力走事件，不进发送路径 |
| 外部三方、开放平台、业务后台低频操作 | HTTP/OpenAPI | `flare-api-gateway` | 稳定公开合同、易鉴权、易文档化。 |
| 管理审计、导出、强制操作 | HTTP Admin facade | `flare-admin-gateway` | 需要 Admin scope、审计原因、分页和限流。 |

## 身份与上下文

所有写请求都必须有可信身份来源。

HTTP/Gateway 推荐 header：

```http
Authorization: Bearer <access_token>
x-app-id: app-1
x-request-id: req-or-idempotency-key
x-trace-id: trace-id
x-device-id: device-1
x-app-id: app-1
```

规则：

- Gateway 只消费认证 provider 返回的 principal。
- 请求体中的 `sender_id`、`app_id` 不能覆盖认证身份。
- 下游 gRPC metadata 必须携带 `x-app-id`、`x-user-id`、`x-request-id`、`x-trace-id`。
- Admin 写操作必须携带 `x-actor-id` 和 `x-audit-reason`。

## 幂等要求

| 字段 | 用途 |
|------|------|
| `client_msg_id` | 消息级幂等，客户端或业务服务端必须稳定生成。 |
| `x-request-id` | 请求级幂等和 trace 关联。 |
| `Idempotency-Key` | HTTP 写请求幂等键，推荐和 `client_msg_id` 关联。 |

重试时不要生成新的 `client_msg_id`，否则 Core 会认为是新业务消息。

HTTP 发送（`POST /api/v1/messages/send`）的调用方应在请求体里自带 `client_msg_id`。没带时网关生成一个 `http_<uuid>`，并在发送处理的每个应答里返回这次实际使用的值：

- 响应头 `x-client-msg-id`（值超过 256 字节或含非可见 ASCII 字符时不带此头，只在响应体里返回）。
- 成功应答的 `data.client_msg_id`。
- 失败应答（400、403、404、422、500、503）在统一错误体顶层多一个可选字段 `client_msg_id`，其余字段不变。

收到 503 `SERVICE_UNAVAILABLE` 这类可重试的失败后，带这个值退避重试，摄入侧按它去重。重试时请求体仍不带 `client_msg_id`，网关会再生成一个新值，Core 会把它当成另一条消息。在进入发送处理之前就被网关拒绝的请求（未认证 401、网关应用准入的 403、限流 429、请求体不是合法 JSON 的 400）没有到达摄入侧，应答不带该字段，换新值重发也不会重复。

## HTTP API

`flare-api-gateway` 当前暴露公共 API 前缀 `/api/v1`。

HTTP API 是公开 facade，不是生产主链高频调用的首选。业务系统和 Core 在同一可信网络内时，推荐直接使用 typed gRPC；HTTP 更适合开放平台、后台、机器人、管理面、低频任务和跨语言快速接入。

| API | 用途 |
|-----|------|
| `POST /api/v1/messages/send` | 服务端/机器人/业务后台发送消息。 |
| `POST /api/v1/messages/events/custom` | 服务端/业务后台提交自定义业务事件，转为 `MessageEventService.ExecuteEvent(EVENT_CUSTOM)`。 |
| `POST /api/v1/messages/recall` | 撤回消息。 |
| `POST /api/v1/messages/consume` | `MessageUserActionService.ConsumeMessage`。登录用户首次打开临时消息。 |
| `GET /api/v1/conversations` | 会话列表。 |
| `GET /api/v1/conversations/participants` | 会话成员分页。 |
| `POST /api/v1/conversations/participants/manage` | 管理会话参与者，需强权限。 |
| `GET /api/v1/presence/users/{user_id}` | 查询在线状态。 |
| `POST /api/v1/presence/users/batch` | 批量查询在线状态。 |
| `POST /api/v1/presence/logout` | 登出/踢下线入口。 |
| `/api/v1/medias/*` | 上传、预签名、文件信息、引用、处理。 |
| `/api-doc/openapi.json` | OpenAPI。 |

### 首次打开临时消息

单聊、群聊的历史和推送只含占位。收件人主动打开时提交 `conversation_id` 和服务端 `message_id`，身份来自登录凭据。每位收件人的所有设备共用一次机会。服务端核验发送时的接收范围、当前成员身份和历史可见性。

成功时 `data.content` 为标准 Base64 编码的 UTF-8 文本或 JPEG、PNG 字节。`data.state` 采用协议枚举名，`data.server_time_ms` 和 `state.expire_at` 均为 Unix 毫秒。文字最多显示 10 秒，图片关闭即清除，两者均受发送后 24 小时的期限限制。最后一位收件人领取或期限到达时，服务端删除正文。再次打开或已超时返回 `MESSAGE_RETENTION_LIFECYCLE_EXPIRED`，无正文。

**禁止自动重试**。响应丢失时查看机会可能已经用掉。正文只在查看期间保留于内存，禁止记录、缓存或回放。接收预发送审核的 Hook 遇到 `transient_content=true` 时只可即时检查，禁止保存原文或摘录。

### HTTP 发送消息

当前 HTTP gateway 会把 `content` 透明包装为 `CustomContent(type = "http.json")`，适合业务后台、机器人、三方 JSON 消息。强类型文本、图片、卡片等更推荐通过 SDK 或内部 typed gRPC 发送。

```bash
curl -X POST "http://127.0.0.1:50050/api/v1/messages/send" \
  -H "Authorization: Bearer $TOKEN" \
  -H "x-app-id: app-1" \
  -H "x-request-id: req-10001" \
  -H "Content-Type: application/json" \
  -d '{
    "conversation_id": "single:alice:bob",
    "client_msg_id": "biz-10001",
    "conversation_type": 1,
    "channel_id": "bob",
    "message_type": 19,
    "content": {
      "type": "order.paid.v1",
      "order_id": "order-9",
      "text": "订单已支付"
    },
    "svid": "mall-service"
  }'
```

发送是异步落库的：成功应答表示已被摄入受理，不等落库；需要确认已落库时以存储侧的持久化事件为准。没有同步落库的发送，请求带 `"sync": true` 回 400 `INVALID_MESSAGE`。

响应：

```json
{
  "code": 0,
  "data": {
    "server_msg_id": "server-id",
    "seq": 42,
    "success": true,
    "client_msg_id": "biz-10001"
  },
  "reason": null,
  "message": null,
  "track": "trace-id"
}
```

暂时无法受理时（响应头同样带 `x-client-msg-id: biz-10001`），带同一 `client_msg_id` 退避重试：

```json
{
  "code": 503,
  "reason": "SERVICE_UNAVAILABLE",
  "message": "",
  "client_msg_id": "biz-10001"
}
```

### HTTP 自定义事件

HTTP facade 只开放 `EVENT_CUSTOM` 的薄封装，适合低频业务状态变更；撤回、已读、reaction 等稳定操作优先使用对应 typed gRPC 或专门 HTTP action API。

```bash
curl -X POST "http://127.0.0.1:50050/api/v1/messages/events/custom" \
  -H "Authorization: Bearer $TOKEN" \
  -H "x-app-id: app-1" \
  -H "x-request-id: req-10002" \
  -H "Content-Type: application/json" \
  -d '{
    "conversation_id": "group:g100",
    "namespace": "mall",
    "name": "order_paid",
    "version": "v1",
    "payload": {
      "order_id": "order-9",
      "amount": 19900
    },
    "attributes": {
      "source": "order-service"
    },
    "svid": "mall-service"
  }'
```

### 查询会话

```bash
curl "http://127.0.0.1:50050/api/v1/conversations?limit=20" \
  -H "Authorization: Bearer $TOKEN" \
  -H "x-app-id: app-1"
```

### 查询成员

```bash
curl "http://127.0.0.1:50050/api/v1/conversations/participants?conversation_id=group:g1&limit=100" \
  -H "Authorization: Bearer $TOKEN" \
  -H "x-app-id: app-1"
```

### 查询在线状态

```bash
curl "http://127.0.0.1:50050/api/v1/presence/users/alice" \
  -H "Authorization: Bearer $TOKEN" \
  -H "x-app-id: app-1"
```

## 内部 gRPC

内部服务和业务系统 Bridge 在可信内网中推荐直接调用 typed gRPC，例如：

| 服务 | 用途 |
|------|------|
| `MessageSendService` | `SendMessage`、`BatchSendMessage`、`SendSystemMessage`、`SendAck`、`SendCustomData`。 |
| `MessageEventService` | `ExecuteEvent`。 |
| `MessageActionService` | 撤回、编辑、删除、已读、reaction、pin、mark。 |
| `ConversationReadService` | 会话列表、详情、成员分页。 |
| `ConversationManageService` | 创建/更新/删除会话、成员管理、强制同步。 |
| `StorageReaderService` | 历史消息、事件、管理查询。 |
| `OnlineService` | presence 和设备状态。 |
| `MediaService` | 上传、文件、引用、对象存储。 |
| `CapabilityService` | 能力发现、授权、插件分发。 |

内部 gRPC 要求：

- 使用内网或 mTLS/service token。
- metadata 透传 `x-app-id`、`x-user-id`、`x-request-id`、`x-trace-id`。
- 外部三方不建议直接暴露内部 gRPC，优先使用 HTTP API 或专门 gRPC facade。
- 高频写路径优先使用 typed gRPC，避免 HTTP JSON facade 的额外转换和合同漂移。

## Hook 接入

Hook 用于把业务规则接入主链，但不污染 Core。Hook 只做同步拦截，只有一个点位 `message.pre_send`，可以放行、
拒绝或改写。只想知道发生了什么的集成走事件，不要写 Hook。线上协议见
[Hook 合同](HOOK-PLUGIN-CONTRACT.md)。

业务系统主链 Hook 推荐使用 gRPC transport；Webhook 适合低频审批、外部系统兼容或临时适配。

Hook 只有一个运行时，在 Message Ingest 里。配置有两个来源：

| 来源 | 放什么 | 改配置 |
|---|---|---|
| 部署文件 | 必需策略，如业务系统的发信门禁 | 改部署，重启；缺失或非法时服务退出 |
| `hook_configs` | 平台和应用配的 Hook | 经 `CapabilityService.Administer` 写入，约一秒生效 |

调用链按来源排：应用 → 平台 → 部署，同来源按 `order`。部署 Hook 在最后，看到的是最终内容。

### PreSend Hook

适合：

- 好友关系校验。
- 群成员/禁言/黑名单校验。
- 风控、敏感词、审核。
- 消息补充展示字段。

示例配置：

```toml
[[pre_send]]
name = "business-policy-pre-send"
description = "发信前业务系统权限校验"
enabled = true
order = 110
timeout_ms = 500
require_success = true

[pre_send.selector]
# apps 省略或为空 = 匹配所有应用；只对部分应用生效时写 apps = ["app-a", "app-b"]
conversation_types = ["single", "group"]
message_types = ["text", "image", "custom"]

[pre_send.transport]
type = "grpc"
endpoint = "discovery://business-policy-hook"

[pre_send.metadata]
hook_operation = "flare.hook.v1.pre_send"
policy = "business_message_permission"
```

失败语义：

| 情况 | `require_success = true` | `require_success = false` |
|---|---|---|
| 目标明确拒绝 | 拒绝发送 | 拒绝发送 |
| 目标超时、不可达、熔断打开 | 回 503，可重试 | 跳过 |
| 改写结果解码失败 | 回 503，保留原消息 | 跳过这次改写 |
| 总时限耗尽 | 回 503 | 跳过 |

每一步的时限取 `timeout_ms` 和总时限剩余的较小值，总时限是 `FLARE_CORE_MESSAGE_INGEST_EXTENSION_PRE_SEND_TIMEOUT_MS`。

## Capability 接入

Capability 用于注册和调度可选能力：

- RTC/SFU。
- 机器人。
- 审核引擎。
- 外部业务插件。
- 风控/反垃圾。

原则：

- Capability 通过能力发现和授权判断是否可用。
- Core 可以调用能力 enrich 或 dispatch，但能力后端失败策略必须明确。
- SFU/RTC 等能力不能成为普通消息链路的强制依赖。

## 业务系统接入

业务系统负责：

- 用户资料。
- 好友关系。
- 黑名单。
- 群资料。
- 群成员、角色、禁言。
- 好友/群业务事件。

Core 需要业务系统提供：

- PreSend Hook：发信前权限校验，生产推荐 gRPC Hook。
- Conversation bridge：创建/更新会话和成员投影，生产推荐 typed gRPC。
- System message/event：把业务变更转为 Core 时间线或事件，生产推荐 typed gRPC。
- Recipient resolver：群成员和单聊接收者解析。

## 媒体接入

文件/图片/视频建议流程：

1. 调用 direct upload API（`/api/v1/medias/uploads/*`）获取上传凭证。`/api/v1/medias/upload-url` 只返回调用方应用下的对象位置，不签名、不登记元数据，不能用于上传。
2. 客户端或业务服务上传对象。
3. 调用 create reference 建立业务引用。
4. 发送 `IMAGE`、`VIDEO`、`FILE` 或 `CUSTOM` 消息，引用 media file id。
5. 消息删除、撤回或业务清理时更新引用或执行孤儿清理。

## 接入检查清单

- 是否明确接入入口：SDK、HTTP、Admin、内部 gRPC、Hook、Capability。
- 主链业务 Hook 是否使用 gRPC transport。
- 高频业务服务到 Core 的调用是否使用 typed gRPC。
- 是否有可信身份和应用上下文。
- 是否所有写请求都有稳定 `client_msg_id` 或 idempotency key。
- 是否区分持久消息和临时通知。
- 是否把好友/群/权限放在业务系统，而不是 Core。
- 是否给 Hook 设置短超时、是否必需和选择器。
- 是否给业务消息使用 typed content 或清晰的 `CustomContent.type`。
- 是否接入 observability：trace id、request id、ledger、MQ lag、DLQ。
