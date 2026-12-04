# Flare Admin Gateway

[English](README.md) · 中文

`flare-admin-gateway` 是 Flare IM Core 的内网管理 API 入口。它只提供安全 API 边界、typed HTTP facade、审计上下文校验和运维只读快照，不提供管理后台页面、业务管理员、角色审批或菜单系统。

代码布局：按服务端统一骨架组织（`interface/`、`bootstrap/`）。它是只转发到 Core 服务的纯网关，所以省略 `domain/`、`application/` 与 `infrastructure/`，HTTP 契约及其与 Core wire 消息的映射放在 `interface/http/convert/`；私有段 `services.admin_gateway` 在 `bootstrap/config.rs` 加载，嵌入 `flare-im-core-service-kit` 的网关共用设置。

## 边界

Core 提供三份公开接入契约：

| 契约 | 职责 |
| --- | --- |
| 用户 / 业务后端 API | `flare-api-gateway` 提供消息、会话、在线与媒体接入。 |
| 管理 API 与管理路由目录 | `flare-admin-gateway` 提供可审计的管理操作，生成的目录公布路由作用域和权限码。 |
| 控制面 gRPC | 工作负载凭服务票据开通应用、凭据和签名密钥，以期望状态投影支持幂等重放。 |

使用方自建控制台，维护员工身份、角色与审批。Core 对外公布权限码词表和员工签名上下文格式。

生产部署建议把 `flare-admin-gateway` 放在内网、VPN、mTLS 或 service mesh policy 后面，不与 public gateway 共用公网暴露面。

## 现有入口

```http
GET  /api/v1/admin/auth/check
GET  /api/v1/admin/capabilities
GET  /api/v1/admin/gateway/health
GET  /api/v1/admin/gateway/upstreams
GET  /api/v1/admin/gateway/routes
GET  /api/v1/admin/gateway/config
POST /api/v1/admin/messages/query
GET  /api/v1/admin/messages/{message_id}
GET  /api/v1/admin/messages/{message_id}/events
POST /api/v1/admin/messages/write-ledger/query
POST /api/v1/admin/messages/export
GET  /api/v1/admin/conversations
GET  /api/v1/admin/conversations/{conversation_id}
GET  /api/v1/admin/conversations/{conversation_id}/participants
GET  /api/v1/admin/users/{user_id}/devices
GET  /api/v1/admin/users/{user_id}/presence
GET  /api/v1/admin/users/{user_id}/push-traces
POST /api/v1/admin/users/{user_id}/kick
POST /api/v1/admin/users/{user_id}/devices/{device_id}/kick
POST /api/v1/admin/app/kick-all
GET  /api/v1/admin/app/runtime
GET  /api/v1/admin/capabilities/catalog
GET  /api/v1/admin/capabilities/app
PUT  /api/v1/admin/capabilities/app/{capability_id}
GET  /api/v1/admin/plugins
GET  /api/v1/admin/hooks
POST /api/v1/admin/hooks
GET  /api/v1/admin/hooks/{hook_id}
PUT  /api/v1/admin/hooks/{hook_id}
DELETE /api/v1/admin/hooks/{hook_id}
PUT  /api/v1/admin/hooks/{hook_id}/status
GET  /api/v1/admin/hooks/{hook_id}/statistics
GET  /api/v1/admin/hooks/{hook_id}/executions
GET  /api/v1/admin/platform/hooks
POST /api/v1/admin/platform/hooks
GET  /api/v1/admin/platform/hooks/points
GET  /api/v1/admin/platform/hooks/profiles
POST /api/v1/admin/platform/hooks/test
GET  /api/v1/admin/platform/hooks/{hook_id}
PUT  /api/v1/admin/platform/hooks/{hook_id}
DELETE /api/v1/admin/platform/hooks/{hook_id}
GET  /api/v1/admin/platform/hooks/{hook_id}/executions
GET  /api/v1/admin/platform/hooks/{hook_id}/statistics
PUT  /api/v1/admin/platform/hooks/{hook_id}/status
GET  /api/v1/admin/platform/plugin-registry/deployments
POST /api/v1/admin/platform/plugin-registry/deployments
PUT  /api/v1/admin/platform/plugin-registry/dev-apps/{app_id}
GET  /api/v1/admin/platform/plugin-registry/versions
GET  /api/v1/admin/platform/plugin-registry/versions/{plugin_id}/{version}
PUT  /api/v1/admin/platform/plugin-registry/versions/{plugin_id}/{version}/state
GET  /api/v1/admin/plugin-registry/bindings/{binding_id}/config
PUT  /api/v1/admin/plugin-registry/bindings/{binding_id}/config
POST /api/v1/admin/plugin-registry/dev
GET  /api/v1/admin/plugin-registry/status
POST /api/v1/admin/plugin-admin/{plugin_id}/{permission}/query
POST /api/v1/admin/plugin-admin/{plugin_id}/{permission}/dispatch
GET  /api/v1/admin/medias/bucket
GET /api/v1/admin/medias/upload-policy
POST /api/v1/admin/medias/uploads/initiate
GET /api/v1/admin/medias/uploads/{upload_id}
POST /api/v1/admin/medias/uploads/presign-parts
POST /api/v1/admin/medias/uploads/commit-parts
POST /api/v1/admin/medias/uploads/complete
POST /api/v1/admin/medias/uploads/abort
GET /api/v1/admin/medias/files/{file_id}/url
GET  /api/v1/admin/medias/objects
POST /api/v1/admin/medias/cleanup-orphaned-assets
POST /api/v1/admin/medias/object-acl
```

会话、在线、踢线、应用运行时、能力目录与开关、插件、Hook 治理以及媒资路由的说明见 [docs/admin-api.md](../docs/admin-api.md)（英文）。路由集合就是共享的 Core 管理路由表 `core_admin::ROUTES`；本清单与 OpenAPI 文档及该表的一致性由测试保证。

本地默认监听 `0.0.0.0:50051`，配置文件为 `config/services/flare-admin-gateway.toml`。

## API 文档

`GET /swagger-ui` 提供 `GET /api-doc/openapi.json` 的 Swagger UI 页面。Swagger UI 的样式与脚本内嵌在二进制中，经 `/swagger-ui/swagger-ui.css` 与 `/swagger-ui/swagger-ui-bundle.js` 提供，页面不加载任何外部资源，隔离网络中也能打开。这两个文件是未经修改的 Swagger UI 5.3.1 `dist/` 产物，许可为 Apache-2.0，许可证与 NOTICE 保存在 `assets/swagger-ui/`。

## 认证边界

目标管理接口的每个请求只带一份 `x-flare-ctx` 员工上下文。管理网关只信部署配置 `services.admin_gateway.issuers[]` 中的签发方注册表。每条登记以 `kid` 关联公钥、允许的权限码前缀、应用范围及能否签发部署级上下文。

调用方签名绑定 HTTP 方法、路径、应用、路由权限码、请求 ID 与过期时间（有效期不超过 60 秒）。路由要求审计原因时一并签入。网关校验签名、签发方授权和路由要求的 `app` 或 `deployment` 作用域，Core 服务按被调方法复验签名上下文。按生成的管理路由目录传递审计原因与幂等键，由被调服务将命令去重与业务写放在同一事务。

前文入口清单对应现有实现，现有请求与部署配置见[管理 API 文档](../docs/admin-api.md)。

## 消息写链路账本查询

`POST /api/v1/admin/messages/write-ledger/query` 用于排查消息从 broker accepted 到 archive/storage/WAL/ACK 的写入状态。该接口是只读内部运维 API，按 Staff 上下文里的应用限定范围，并且请求体至少包含 `server_id`、`conversation_id`、`write_state`、`failed_only=true` 或 `updated_after/updated_before` 之一，避免误触发大表扫描。

示例：

```json
{
  "conversation_id": "conv-1",
  "failed_only": true,
  "updated_after": 1700000000,
  "limit": 100
}
```

典型 `write_state` 包括 `broker_accepted`、`archive_persisted`、`storage_persisted`、`wal_cleaned`、`ack_published` 以及 `wal_cleanup_failed`、`ack_publish_failed` 等失败状态。

### 插件包登记

用包的 SHA-256 和大小调用 `POST /api/v1/admin/deployment/plugin-registry/uploads`。
按返回的头把包 PUT 到预签名地址，再把引用交给
`POST /api/v1/admin/deployment/plugin-registry/versions`，随登记提交审计原因与幂等键。
部署需登记外部 HTTP 签发方并为 Core 网关配置下游签名密钥。
暂存区与错误约定见[部署要求](../README.zh-CN.md#插件包登记的部署要求)。
