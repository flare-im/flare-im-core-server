# Core Platform API

API Gateway 的 Service 受众提供以下操作。

| 操作 | API Key scope |
| --- | --- |
| `GET /platform/v1/apps/{app_id}/conversations/{conversation_id}/participants` | `platform.conversations.read` |
| `POST /platform/v1/apps/{app_id}/conversations/{conversation_id}/system-messages` | `platform.messages.send` |

成员查询返回活跃成员的 ID 与角色，并用 `next_cursor` 和 `has_more` 分页。
`limit` 缺省 50，取值 1–100。游标由服务签发，按原值传回。

网关从 gRPC 描述集注册路由，并在 `/api-doc/openapi.json` 发布当前 OpenAPI。
请求通过与应用绑定的 API Key 准入。网关把 Service 受众、应用和权限签入下游
上下文，Conversation 与 Message Ingest 在执行前各自复验。

## 配置

在 [API Gateway 配置](../config/services/flare-api-gateway.toml)启用
`[services.api_gateway.platform]`。配置 API Key pepper、下游签名密钥和
凭据订阅者密钥。在 [Capability 配置](../config/services/flare-capability.toml)
登记凭据订阅者公钥及快照、Watch 权限。下游服务信任该 Service 签发者
`api-gateway` 的公钥。

只把部署控制的代理网段加入 `trusted_proxy_cidrs`。Capability 发布按应用的凭据
快照，网关据此校验 API Key、scope、来源、应用状态和撤销版本。

## 验证

```bash
cargo test -p flare-api-gateway --test integration_test
```

隔离 PostgreSQL 的凭据快照验证见 `make test-credential-projection`。
