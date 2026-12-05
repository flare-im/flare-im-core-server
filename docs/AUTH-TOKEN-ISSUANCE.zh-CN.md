# Core 应用令牌的签发、刷新与验签

Core HTTP、WebSocket 和 QUIC 接受同一种应用令牌。签发方提供按应用绑定的公钥和吊销快照，
两个网关复用本地验签，检查签发方、应用、受众、用途、到期时间与吊销状态。

## 从业务会话换取

1. 业务后端校验自己的 opaque 会话，确定用户、应用和设备。
2. 后端用该应用的服务端签发凭据调用 `POST /api/v1/auth/tokens`。签发方只允许为凭据绑定的应用签发。
3. 后端把返回的应用令牌交给客户端。客户端用同一枚令牌连接 Core，并在 HTTPS 请求中放入 `Authorization: Bearer`。

应用公开登录接口中的会话校验归使用方。签发凭据、签名私钥留在服务端。

使用 `AppProjectionService.UpsertApp` 开通应用时，Capability 同步发布已配置的换领验签公钥。
已开通应用补登公钥或轮换时，先用 `ApplicationTokenProjectionService.RegisterVerificationKey` 发布应用级公钥，
再切换签名私钥和 `key_generation`。在旧令牌到期后退役旧公钥。
换领和刷新都要求公钥已发布且与私钥匹配。网关快照仍在有效期、但尚未收到新公钥时，最多等待现有 Watch 三秒。

## 刷新和吊销

使用方后端可以重新验证会话并签发新令牌。托管令牌的 Core SDK 使用 `POST /api/v1/auth/tokens/refresh`。
网关从权威服务的 Snapshot + Watch 获取吊销变化。Watch 无变更也在 20 秒内确认版本。
首次未就绪或最后一次确认超过 60 秒时返回可重试的 503。

版本化材料和签名令牌属于同一份[认证接入契约](../flare-api-gateway/README.zh-CN.md#应用令牌与签发方快照)。

刷新时将 `refresh_token` 放进 JSON 请求体。按用户吊销时向 `POST /api/v1/auth/revoke` 提交 `app_id`、`app_secret` 和 `user_id`。
