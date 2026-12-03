//! `services.api_gateway`：API Gateway 的私有段与加载。

use std::net::SocketAddr;

use flare_im_core_service_kit::app_runtime::AppAccessPolicy;
use flare_im_core_service_kit::config::{ServiceMetrics, nats_url, postgres, problem, redis};
use flare_im_core_service_kit::gateway::{
    GatewayAuthSettings, GatewayGrpcSettings, RateLimitConfig, is_weak_token_secret,
    validate_max_body_size,
};
use flare_im_server_runtime::auth::{AuthProviderConfig, TrustedIssuerConfig};
use flare_im_server_runtime_config::{
    ConfigError, ConfigTree, Nats, Postgres, Problems, Redis, ResourceRef, RuntimeSections, Secret,
    ServiceSection, Validate, ValidateContext, collect,
};
use serde::Deserialize;

use crate::interface::http::platform::PlatformSettings;

const TOKEN_SECRET_ENV: &str = "FLARE_CORE_API_GATEWAY_TOKEN_SECRET";
const CTX_PRIVATE_KEY_ENV: &str = "FLARE_CORE_INTERNAL_CTX_PRIVATE_KEY";

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApiGatewaySection {
    pub listen: Option<SocketAddr>,
    pub metrics: Option<ServiceMetrics>,
    /// 就绪与健康检查的依赖（`name=host:port`）。
    #[serde(default)]
    pub health_targets: Vec<String>,
    /// 请求体上限（字节），缺省 16 MiB。
    pub max_body_size: Option<usize>,
    #[serde(default)]
    pub grpc: GatewayGrpcSettings,
    #[serde(default)]
    pub auth: GatewayAuthSettings,
    #[serde(default)]
    pub rate_limit: RateLimitConfig,
    /// 本地 HMAC 签发的密钥，至少 32 字节随机值。
    #[serde(default = "default_token_secret")]
    pub token_secret: Secret,
    #[serde(default = "default_token_issuer")]
    pub token_issuer: String,
    #[serde(default = "default_token_ttl_seconds")]
    pub token_ttl_seconds: u64,
    /// 刷新令牌有效期（秒，长效，支撑 7x24 免重登），缺省 30 天。
    #[serde(default = "default_refresh_token_ttl_seconds")]
    pub refresh_token_ttl_seconds: u64,
    /// 令牌撤销/轮换存储；不配则无状态（撤销为空操作）。
    pub token_store: Option<ResourceRef<Redis>>,
    #[serde(default = "default_token_store_namespace")]
    pub token_store_namespace: String,
    /// 额外信任的 JWT 发行方（如业务系统登录 token）。
    #[serde(default)]
    pub trusted_token_issuers: Vec<TrustedIssuerSettings>,
    /// 应用令牌公钥（本地验应用签发的终端用户令牌）；不配则不本地验。
    #[serde(default)]
    pub application_tokens: flare_im_core_service_kit::application_tokens::ApplicationTokenKeys,
    /// HTTP 发送与能力分发给下游签身份上下文用的 Cell 私钥（PEM）。
    #[serde(default = "default_ctx_private_key")]
    pub ctx_private_key: Secret,
    /// 未知 / 不可用应用的接入策略；生产用 strict。
    #[serde(default)]
    pub app_policy: AppAccessPolicy,
    /// 应用运行时投影库（`apps` 表）；strict 与 Platform 都需要。
    pub app_runtime: Option<ResourceRef<Postgres>>,
    /// 用量预聚合（`api.calls`）上报的 NATS；不配则不上报。
    pub usage: Option<ResourceRef<Nats>>,
    pub usage_window_secs: Option<u64>,
    /// 浏览器 / 原生 SDK 的通用能力分发入口（`/api/v1/capabilities/dispatch`）；关时回 500。
    #[serde(default)]
    pub capability_dispatch: bool,
    /// API Key 分区（`/platform/v1`）；写了这张表即开启。
    pub platform: Option<PlatformSettings>,
}

/// 额外信任的 JWT 发行方：密钥只写引用。
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TrustedIssuerSettings {
    pub issuer: String,
    pub secret: Secret,
}

fn default_token_secret() -> Secret {
    Secret::env_default(TOKEN_SECRET_ENV)
}

fn default_ctx_private_key() -> Secret {
    Secret::env_default(CTX_PRIVATE_KEY_ENV)
}

fn default_token_issuer() -> String {
    "flare-im-core".into()
}

fn default_token_ttl_seconds() -> u64 {
    3600
}

fn default_refresh_token_ttl_seconds() -> u64 {
    flare_im_server_runtime::auth::DEFAULT_REFRESH_TTL_SECS
}

fn default_token_store_namespace() -> String {
    "flare".into()
}

impl ServiceSection for ApiGatewaySection {
    const KEY: &'static str = "api_gateway";
}

impl Validate for ApiGatewaySection {
    fn validate(&self, cx: &ValidateContext<'_>, out: &mut Problems) {
        validate_max_body_size(self.max_body_size, out);
        out.nested("grpc", &self.grpc, cx);
        out.nested("auth", &self.auth, cx);
        out.nested("application_tokens", &self.application_tokens, cx);
        out.nested("rate_limit", &self.rate_limit, cx);
        // 缺失的密钥已由加载报出；这里只查拿到的值是否太弱。
        let secret = self.token_secret.expose();
        if !secret.is_empty() && is_weak_token_secret(secret) {
            out.push(
                "token_secret",
                format!(
                    "is weak or a known development placeholder; set {} to a random secret of at least 32 bytes",
                    self.token_secret.reference()
                ),
            );
        }
        if self.token_ttl_seconds == 0 {
            out.push("token_ttl_seconds", "cannot be 0");
        }
        if self.app_policy == AppAccessPolicy::Strict && self.app_runtime.is_none() {
            out.push("app_runtime", "is required when app_policy = \"strict\"");
        }
        if self.platform.is_some() && self.app_runtime.is_none() {
            out.push("app_runtime", "is required by the platform partition");
        }
        if let Some(platform) = &self.platform {
            out.nested("platform", platform, cx);
        }
        if self
            .usage_window_secs
            .is_some_and(|s| !(10..=3600).contains(&s))
        {
            out.push("usage_window_secs", "must be 10..=3600");
        }
    }
}

pub struct ApiGatewayConfig {
    pub runtime: RuntimeSections,
    pub service: ApiGatewaySection,
    /// 由 `service.auth` 解析出的认证配置。
    pub auth: AuthProviderConfig,
    pub trusted_token_issuers: Vec<TrustedIssuerConfig>,
    pub token_store_url: Option<String>,
    /// 投影库的连接串与连接数上限。
    pub app_runtime: Option<(String, u32)>,
    pub usage_url: Option<String>,
}

impl ApiGatewayConfig {
    pub fn load(tree: &ConfigTree) -> Result<Self, ConfigError> {
        collect(|p| {
            let service: ApiGatewaySection = p.take(tree.service())?;
            let auth = p.take(
                service
                    .auth
                    .provider_config()
                    .map_err(|why| problem("services.api_gateway.auth.app_credentials", why)),
            );
            let token_store_url = match &service.token_store {
                Some(r) => Some(p.take(redis(tree, r))?.url),
                None => None,
            };
            let app_runtime = match &service.app_runtime {
                Some(r) => {
                    let pg = p.take(postgres(tree, r))?;
                    Some((pg.url, pg.max_connections.unwrap_or(2)))
                }
                None => None,
            };
            let usage_url = match &service.usage {
                Some(r) => Some(p.take(nats_url(tree, r))?),
                None => None,
            };
            let trusted_token_issuers = service
                .trusted_token_issuers
                .iter()
                .map(|t| TrustedIssuerConfig {
                    issuer: t.issuer.clone(),
                    secret: t.secret.expose().to_string(),
                })
                .collect();
            Some(Self {
                runtime: tree.runtime().clone(),
                auth: auth?,
                trusted_token_issuers,
                token_store_url,
                app_runtime,
                usage_url,
                service,
            })
        })
    }
}
