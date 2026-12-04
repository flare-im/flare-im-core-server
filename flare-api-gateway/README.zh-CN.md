# Core API 网关

[English](README.md) · 中文

Core HTTP 监听承载终端用户和服务账号。内置描述集定义 HTTP 绑定、请求限制、超时与受众策略。
`GET /api-doc/openapi.json` 提供生成契约，`/health` 查询存活，`/readyz` 查询监听与配置的依赖状态。
指标监听应配置在私有网络。

## 应用令牌与签发方快照

Core HTTP、WebSocket 与 QUIC 本地验同一枚应用令牌。Core-only 部署由 Capability 签发应用令牌。
在 `services.capability.control_issuers` 登记订阅者工作负载，授权
`flare-core-application-token-material` 受众及 `flare.control.v1.ApplicationTokenMaterialService`
的 Snapshot 和 Watch。两个网关通过各自 `application_tokens.signing_key` 引用工作负载签名私钥。

所有部署的验签材料投影均归 Capability。绑定应用的发布工作负载经
`ApplicationTokenProjectionService` 登记 Ed25519 公钥，轮换重叠期结束后退役旧 `kid`。
JWT 有效期最长一小时。Online 在执行连接侧副作用前把会话吊销写入同一份投影。

业务后端先验自己的会话，再凭应用换取凭据及已验证的身份向 Core 换令牌。[查看令牌契约](../docs/AUTH-TOKEN-ISSUANCE.zh-CN.md)。

首次装入快照前，需认证的 HTTP 请求返回 503 `AUTH_MATERIAL_NOT_READY`。超过 60 秒未确认当前版本，
返回 503 `AUTH_MATERIAL_STALE`。指标 `gateway_auth_material_age_seconds` 记录距上次确认的时长。

## 服务账号与媒体

配置 `services.api_gateway.platform` 开启 API Key 受众。为订阅者登记
`flare-core-gateway-credentials` 受众及 `flare.control.v1.GatewayCredentialSnapshotService` 的两条操作。
分别配置 API Key pepper、工作负载签名密钥和服务账号上下文签名密钥。按部署登记提供来源 IP 的可信代理网段。

先向 `/api/v1/medias/uploads/initiate` 提交媒体元数据，再把内容 PUT 到 Media 返回的预签名对象地址，
最后调用 `/api/v1/medias/uploads/complete`。分片上传在完成前申请分片地址并提交已上传分片的回执。

员工操作经 [Core 管理网关](../flare-admin-gateway/README.zh-CN.md)。
