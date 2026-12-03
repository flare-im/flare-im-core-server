//! 两个 HTTP 网关（API Gateway、Admin Gateway）共用的设置类型。
//!
//! 网关的私有段（`services.api_gateway` / `services.admin_gateway`）嵌入这里的类型化设置，
//! 加载时经 [`GatewaySettings::new`] 组合成运行期快照。下游路由一律是 `discovery://<发现名>`；
//! 静态注册模式与发现失败时的回退地址都取 `registry.static.core.<段键>` 地址簿，不再按网关 × 下游
//! 两两写覆盖。

use std::net::SocketAddr;

use flare_im_server_runtime::auth::{AppCredential, AuthProviderConfig, AuthProviderMode};
use flare_im_server_runtime_config::{Problems, Secret, Validate, ValidateContext};
use serde::Deserialize;

use crate::clients::CapabilityDownstreamConfig;
pub use crate::clients::DownstreamGrpcConfig as GatewayGrpcConfig;
use crate::discovery::{RegistryView, discovery_route_authority};
use crate::service_names::{
    CAPABILITY, CONVERSATION, MEDIA, MESSAGE_INGEST, ORCHESTRATOR, PUSH_PROXY, SIGNALING_ONLINE,
    STORAGE_READER,
};

/// 哪个网关：决定缺省值与追踪名。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GatewayScope {
    Api,
    Admin,
}

impl GatewayScope {
    /// 请求体上限的缺省值：API Gateway 16 MiB，Admin Gateway 10 MiB。
    pub fn default_max_body_size(self) -> usize {
        match self {
            Self::Api => 16 * 1024 * 1024,
            Self::Admin => 10 * 1024 * 1024,
        }
    }

    /// 一次下游调用的请求超时缺省（秒）：API Gateway 10 秒；Admin Gateway 5 秒，管理调用是
    /// 操作员在等的同步请求，慢下游要尽快回 504 而不是挂住控制台。
    pub fn default_request_timeout_secs(self) -> u64 {
        match self {
            Self::Api => 10,
            Self::Admin => 5,
        }
    }

    fn service_name(self) -> &'static str {
        match self {
            Self::Api => "flare-api-gateway",
            Self::Admin => "flare-admin-gateway",
        }
    }
}

/// 网关运行期快照：处理器经 `Extension` 读取。
#[derive(Debug, Clone)]
pub struct GatewaySettings {
    pub server: ServerConfig,
    pub grpc: GatewayGrpcConfig,
    /// 只有 API Gateway 用；Admin Gateway 恒为默认值（它只验网关签的 Staff 上下文）。
    pub auth: AuthProviderConfig,
    /// 只有 API Gateway 限流；Admin Gateway 恒为 [`RateLimitConfig::not_applied`]。
    pub rate_limit: RateLimitConfig,
    pub tracing: TracingConfig,
}

/// HTTP 监听与请求体上限（Admin Gateway 在 `/gateway/config` 快照里回报）。
#[derive(Debug, Clone)]
pub struct ServerConfig {
    pub bind: String,
    pub port: u16,
    /// 回报用；网关不做整体请求超时。
    pub timeout_secs: u64,
    pub max_body_size: usize,
}

/// `services.api_gateway.rate_limit`：进程内令牌桶。
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct RateLimitConfig {
    pub enabled: bool,
    pub requests_per_second: u32,
    pub burst_capacity: u32,
}

impl Default for RateLimitConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            requests_per_second: 1000,
            burst_capacity: 2000,
        }
    }
}

impl RateLimitConfig {
    /// 不做请求限流的网关（Admin Gateway）报告的取值：关闭，速率与突发都是 0。
    pub fn not_applied() -> Self {
        Self {
            enabled: false,
            requests_per_second: 0,
            burst_capacity: 0,
        }
    }
}

impl Validate for RateLimitConfig {
    fn validate(&self, _cx: &ValidateContext<'_>, out: &mut Problems) {
        if self.enabled && self.requests_per_second == 0 {
            out.push("requests_per_second", "cannot be 0 when enabled");
        }
    }
}

/// 追踪快照（回报用）；日志与追踪按 `observability` 初始化。
#[derive(Debug, Clone)]
pub struct TracingConfig {
    pub enabled: bool,
    pub service_name: String,
    pub sample_rate: f64,
}

/// 私有段里的 `grpc`：下游调用的建连与请求超时。
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct GatewayGrpcSettings {
    /// 静态地址一次建连的上限（秒）；缺省 2，与 `StaticChannelPolicy::DEFAULT` 一致。
    pub connect_timeout_secs: u64,
    /// 一次下游调用的请求超时（秒）；缺省按网关（[`GatewayScope::default_request_timeout_secs`]）。
    pub request_timeout_secs: Option<u64>,
}

impl Default for GatewayGrpcSettings {
    fn default() -> Self {
        Self {
            connect_timeout_secs: 2,
            request_timeout_secs: None,
        }
    }
}

impl Validate for GatewayGrpcSettings {
    fn validate(&self, _cx: &ValidateContext<'_>, out: &mut Problems) {
        if self.connect_timeout_secs == 0 {
            out.push("connect_timeout_secs", "cannot be 0");
        }
        // 0 会让每次下游调用立即超时。
        if self.request_timeout_secs == Some(0) {
            out.push("request_timeout_secs", "cannot be 0");
        }
    }
}

impl GatewayGrpcSettings {
    /// 下游路由：全部走 `discovery://`，静态模式与发现失败的回退取地址簿（没有条目则不回退）。
    pub fn downstream(
        &self,
        scope: GatewayScope,
        registry: &(impl RegistryView + ?Sized),
    ) -> GatewayGrpcConfig {
        let fallback = |name: &str| registry.static_endpoint(name).unwrap_or_default();
        GatewayGrpcConfig {
            media_service_url: discovery_route_authority(MEDIA),
            message_ingest_service_url: discovery_route_authority(MESSAGE_INGEST),
            message_orchestrator_service_url: discovery_route_authority(ORCHESTRATOR),
            conversation_service_url: discovery_route_authority(CONVERSATION),
            online_service_url: discovery_route_authority(SIGNALING_ONLINE),
            storage_reader_service_url: discovery_route_authority(STORAGE_READER),
            push_proxy_service_url: discovery_route_authority(PUSH_PROXY),
            media_static_fallback: fallback(MEDIA),
            message_ingest_static_fallback: fallback(MESSAGE_INGEST),
            message_orchestrator_static_fallback: fallback(ORCHESTRATOR),
            conversation_static_fallback: fallback(CONVERSATION),
            online_static_fallback: fallback(SIGNALING_ONLINE),
            storage_reader_static_fallback: fallback(STORAGE_READER),
            push_proxy_static_fallback: fallback(PUSH_PROXY),
            connect_timeout_secs: self.connect_timeout_secs,
            request_timeout_secs: self
                .request_timeout_secs
                .unwrap_or_else(|| scope.default_request_timeout_secs()),
        }
    }
}

/// Admin Gateway 的可选下游 Capability：`discovery://flare-capability`，回退取地址簿。
pub fn capability_downstream(
    registry: &(impl RegistryView + ?Sized),
) -> CapabilityDownstreamConfig {
    CapabilityDownstreamConfig {
        service_url: discovery_route_authority(CAPABILITY),
        static_fallback: registry.static_endpoint(CAPABILITY).unwrap_or_default(),
    }
}

/// `services.api_gateway.auth`：客户端令牌的验证与签发。
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct GatewayAuthSettings {
    pub mode: AuthProviderMode,
    /// 业务方的验证 hook（`http_hook` 必填；`core_jwt` 下作三方验证兜底）。
    pub hook_url: Option<String>,
    pub hook_timeout_ms: u64,
    pub hook_secret_header: String,
    /// 发给 hook 的共享密钥（可选）。
    pub hook_secret: Option<Secret>,
    /// `http_hook` 模式下签发/刷新的转发地址；不配则签发接口回 501。
    pub hook_issue_url: Option<String>,
    /// 联调开关：不带 app 凭据、直接按 userId 签发。生产档位拒绝。
    pub dev_issue: bool,
    /// 业务后端签发凭据 `app1:secret1,app2:secret2`（可选）。
    pub app_credentials: Option<Secret>,
    /// 刷新宽限：令牌过期后多久内仍可换新（秒）。
    pub refresh_grace_secs: u64,
}

impl Default for GatewayAuthSettings {
    fn default() -> Self {
        let base = AuthProviderConfig::default();
        Self {
            mode: base.mode,
            hook_url: None,
            hook_timeout_ms: base.hook_timeout_ms,
            hook_secret_header: base.hook_secret_header,
            hook_secret: None,
            hook_issue_url: None,
            dev_issue: false,
            app_credentials: None,
            refresh_grace_secs: base.refresh_grace_secs,
        }
    }
}

fn non_empty(value: &Option<String>) -> Option<&str> {
    value.as_deref().map(str::trim).filter(|s| !s.is_empty())
}

fn is_http_url(value: &str) -> bool {
    value.starts_with("http://") || value.starts_with("https://")
}

impl GatewayAuthSettings {
    fn parsed_credentials(&self) -> Result<Vec<AppCredential>, String> {
        match self.app_credentials.as_ref().map(Secret::expose) {
            Some(raw) if !raw.trim().is_empty() => {
                AppCredential::parse_list(raw).map_err(|e| e.to_string())
            }
            _ => Ok(Vec::new()),
        }
    }

    /// 解析成运行时的认证配置；凭据格式错误时说明原因，不带值。
    pub fn provider_config(&self) -> Result<AuthProviderConfig, String> {
        Ok(AuthProviderConfig {
            mode: self.mode,
            hook_url: non_empty(&self.hook_url).map(str::to_string),
            hook_timeout_ms: self.hook_timeout_ms,
            hook_secret_header: self.hook_secret_header.clone(),
            hook_secret: self
                .hook_secret
                .as_ref()
                .map(|s| s.expose().to_string())
                .filter(|s| !s.trim().is_empty()),
            hook_issue_url: non_empty(&self.hook_issue_url).map(str::to_string),
            dev_issue: self.dev_issue,
            app_credentials: self.parsed_credentials()?,
            refresh_grace_secs: self.refresh_grace_secs,
        })
    }
}

impl Validate for GatewayAuthSettings {
    fn validate(&self, cx: &ValidateContext<'_>, out: &mut Problems) {
        let hook_url = non_empty(&self.hook_url);
        if self.mode == AuthProviderMode::HttpHook && hook_url.is_none() {
            out.push("hook_url", "is required when mode = \"http_hook\"");
        }
        if let Some(url) = hook_url {
            if !is_http_url(url) {
                out.push("hook_url", "must be http:// or https://");
            }
            if self.hook_timeout_ms == 0 {
                out.push("hook_timeout_ms", "cannot be 0");
            }
            if self.hook_secret_header.trim().is_empty() {
                out.push("hook_secret_header", "cannot be empty");
            }
        }
        if non_empty(&self.hook_issue_url).is_some_and(|url| !is_http_url(url)) {
            out.push("hook_issue_url", "must be http:// or https://");
        }
        if self.refresh_grace_secs == 0 {
            out.push("refresh_grace_secs", "cannot be 0");
        }
        if let Err(why) = self.parsed_credentials() {
            out.push("app_credentials", why);
        }
        // 开着它，任何能访问网关的人都能不带凭据按任意 userId 拿到令牌。
        if self.dev_issue && cx.deployment.tier == flare_im_server_runtime_config::Tier::Production
        {
            out.push(
                "dev_issue",
                "is forbidden at tier production: dev issuance mints tokens for any userId without app credentials",
            );
        }
    }
}

impl GatewaySettings {
    pub fn new(
        scope: GatewayScope,
        listen: SocketAddr,
        max_body_size: Option<usize>,
        grpc: GatewayGrpcConfig,
        auth: AuthProviderConfig,
        rate_limit: RateLimitConfig,
    ) -> Self {
        Self {
            server: ServerConfig {
                bind: listen.ip().to_string(),
                port: listen.port(),
                timeout_secs: 30,
                max_body_size: max_body_size.unwrap_or_else(|| scope.default_max_body_size()),
            },
            grpc,
            auth,
            rate_limit,
            tracing: TracingConfig {
                enabled: true,
                service_name: scope.service_name().to_string(),
                sample_rate: 1.0,
            },
        }
    }
}

/// 请求体上限 0 会让每个带请求体的请求都被拒。
pub fn validate_max_body_size(max_body_size: Option<usize>, out: &mut Problems) {
    if max_body_size == Some(0) {
        out.push("max_body_size", "cannot be 0");
    }
}

/// 令牌签名密钥是否太弱：短于 32 字节或是已知的开发占位值。
pub fn is_weak_token_secret(secret: &str) -> bool {
    let normalized = secret.trim().to_ascii_lowercase();
    secret.len() < 32
        || matches!(
            normalized.as_str(),
            "insecure-secret" | "change-me" | "change-me-in-production" | "secret" | "password"
        )
        || normalized.contains("change-me")
        || normalized.starts_with("insecure")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::PRODUCT;
    use crate::discovery::StaticChannelPolicy;
    use flare_im_server_runtime_config::{ConfigArgs, ConfigError, ConfigTree, ServiceSection};
    use std::time::Duration;

    /// 测试用的私有段：只嵌入网关共用的设置。
    #[derive(Debug, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Section {
        #[serde(default)]
        max_body_size: Option<usize>,
        #[serde(default)]
        grpc: GatewayGrpcSettings,
        #[serde(default)]
        auth: GatewayAuthSettings,
        #[serde(default)]
        rate_limit: RateLimitConfig,
    }

    impl ServiceSection for Section {
        const KEY: &'static str = "api_gateway";
    }

    impl Validate for Section {
        fn validate(&self, cx: &ValidateContext<'_>, out: &mut Problems) {
            validate_max_body_size(self.max_body_size, out);
            out.nested("grpc", &self.grpc, cx);
            out.nested("auth", &self.auth, cx);
            out.nested("rate_limit", &self.rate_limit, cx);
        }
    }

    fn tree(set: &[(&str, &str)], vars: &[(&str, &str)]) -> ConfigTree {
        let args = ConfigArgs {
            set: set
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
            ..ConfigArgs::default()
        };
        ConfigTree::from_sources(
            &PRODUCT,
            &args,
            vars.iter().map(|(k, v)| (k.to_string(), v.to_string())),
        )
        .expect("runtime sections")
    }

    fn load(set: &[(&str, &str)], vars: &[(&str, &str)]) -> Result<Section, ConfigError> {
        tree(set, vars).service::<Section>()
    }

    fn paths(err: ConfigError) -> Vec<String> {
        err.problems.into_iter().map(|p| p.path).collect()
    }

    #[test]
    fn defaults_match_the_previous_built_in_values() {
        let section = load(&[], &[]).unwrap();
        let auth = section.auth.provider_config().unwrap();
        assert_eq!(auth.mode, AuthProviderMode::CoreJwt);
        assert_eq!(auth.hook_url, None);
        assert!(auth.app_credentials.is_empty());
        assert!(section.rate_limit.enabled);
        assert_eq!(section.rate_limit.requests_per_second, 1000);
        assert_eq!(section.rate_limit.burst_capacity, 2000);

        let tree = tree(&[], &[]);
        let registry = &tree.runtime().registry;
        let api = section.grpc.downstream(GatewayScope::Api, registry);
        assert_eq!(api.request_timeout_secs, 10);
        assert_eq!(api.static_channel_policy(), StaticChannelPolicy::DEFAULT);
        assert_eq!(
            api.message_ingest_service_url,
            "discovery://flare-message-ingest"
        );
        assert_eq!(api.push_proxy_service_url, "discovery://flare-push-proxy");
        let admin = section.grpc.downstream(GatewayScope::Admin, registry);
        assert_eq!(admin.request_timeout_secs, 5);

        let settings = GatewaySettings::new(
            GatewayScope::Admin,
            "127.0.0.1:50051".parse().unwrap(),
            section.max_body_size,
            admin,
            AuthProviderConfig::default(),
            RateLimitConfig::not_applied(),
        );
        assert_eq!(settings.server.max_body_size, 10 * 1024 * 1024);
        assert_eq!(settings.server.port, 50051);
        assert_eq!(settings.tracing.service_name, "flare-admin-gateway");
    }

    /// 静态回退取地址簿；没有条目的下游不回退。
    #[test]
    fn static_fallbacks_come_from_the_address_book() {
        let tree = tree(
            &[
                ("registry.static.core.media", "\"http://media:60081\""),
                ("registry.static.core.capability", "\"http://cap:50110/\""),
            ],
            &[],
        );
        let registry = &tree.runtime().registry;
        let grpc = GatewayGrpcSettings::default().downstream(GatewayScope::Admin, registry);
        assert_eq!(grpc.media_static_fallback, "http://media:60081");
        assert_eq!(grpc.conversation_static_fallback, "");
        assert_eq!(
            capability_downstream(registry),
            CapabilityDownstreamConfig {
                service_url: "discovery://flare-capability".into(),
                static_fallback: "http://cap:50110".into(),
            }
        );
    }

    #[test]
    fn timeouts_and_body_size_reject_zero() {
        let section = load(
            &[
                ("services.api_gateway.grpc.connect_timeout_secs", "7"),
                ("services.api_gateway.grpc.request_timeout_secs", "3"),
            ],
            &[],
        )
        .unwrap();
        let grpc = section
            .grpc
            .downstream(GatewayScope::Api, &tree(&[], &[]).runtime().registry);
        assert_eq!(grpc.request_timeout_secs, 3);
        assert_eq!(
            grpc.static_channel_policy(),
            StaticChannelPolicy {
                connect_timeout: Duration::from_secs(7),
                ..StaticChannelPolicy::DEFAULT
            }
        );

        let err = load(
            &[
                ("services.api_gateway.grpc.connect_timeout_secs", "0"),
                ("services.api_gateway.grpc.request_timeout_secs", "0"),
                ("services.api_gateway.max_body_size", "0"),
            ],
            &[],
        )
        .unwrap_err();
        let mut got = paths(err);
        got.sort();
        assert_eq!(
            got,
            [
                "services.api_gateway.grpc.connect_timeout_secs",
                "services.api_gateway.grpc.request_timeout_secs",
                "services.api_gateway.max_body_size",
            ]
        );
    }

    #[test]
    fn unknown_keys_are_rejected() {
        let err = load(
            &[("services.api_gateway.grpc.media_service_url", "\"x\"")],
            &[],
        )
        .unwrap_err();
        assert!(err.to_string().contains("media_service_url"), "{err}");
    }

    #[test]
    fn auth_mode_parses_only_canonical_values() {
        assert!(load(&[("services.api_gateway.auth.mode", "\"http_hook\"")], &[]).is_err());
        for alias in ["jwt", "core", "hook", "external"] {
            assert!(
                load(
                    &[("services.api_gateway.auth.mode", &format!("\"{alias}\""))],
                    &[]
                )
                .is_err(),
                "{alias} must not be accepted as an auth mode"
            );
        }
    }

    /// http_hook 要 URL；格式、超时、限流 0 都在加载时报出，一次全部列出。
    #[test]
    fn hook_and_rate_limit_problems_are_reported_together() {
        let err = load(
            &[
                ("services.api_gateway.auth.mode", "\"http_hook\""),
                ("services.api_gateway.auth.hook_issue_url", "\"ftp://x\""),
                ("services.api_gateway.auth.refresh_grace_secs", "0"),
                ("services.api_gateway.rate_limit.requests_per_second", "0"),
            ],
            &[],
        )
        .unwrap_err();
        let mut got = paths(err);
        got.sort();
        assert_eq!(
            got,
            [
                "services.api_gateway.auth.hook_issue_url",
                "services.api_gateway.auth.hook_url",
                "services.api_gateway.auth.refresh_grace_secs",
                "services.api_gateway.rate_limit.requests_per_second",
            ]
        );

        let ok = load(
            &[
                ("services.api_gateway.auth.mode", "\"http_hook\""),
                (
                    "services.api_gateway.auth.hook_url",
                    "\"https://auth.example.com/v\"",
                ),
                (
                    "services.api_gateway.auth.hook_secret",
                    "\"env:HOOK_SECRET\"",
                ),
            ],
            &[("HOOK_SECRET", "hook-secret-value")],
        )
        .unwrap()
        .auth
        .provider_config()
        .unwrap();
        assert_eq!(ok.hook_secret.as_deref(), Some("hook-secret-value"));
    }

    /// 凭据只能是引用；格式错误的报错不带值。
    #[test]
    fn app_credentials_are_secret_references() {
        assert!(
            load(
                &[("services.api_gateway.auth.app_credentials", "\"0:literal\"")],
                &[]
            )
            .is_err()
        );
        let set = [(
            "services.api_gateway.auth.app_credentials",
            "\"env:APP_CREDS\"",
        )];
        let auth = load(&set, &[("APP_CREDS", "0:business-backend-secret-16+")])
            .unwrap()
            .auth
            .provider_config()
            .unwrap();
        assert_eq!(auth.app_credentials.len(), 1);
        assert_eq!(auth.app_credentials[0].app_id, "0");

        let err = load(&set, &[("APP_CREDS", "0:short-marker")]).unwrap_err();
        assert!(!err.to_string().contains("short-marker"), "{err}");
        assert_eq!(paths(err), ["services.api_gateway.auth.app_credentials"]);
    }

    #[test]
    fn production_refuses_dev_issue() {
        let set = [("services.api_gateway.auth.dev_issue", "true")];
        assert!(load(&set, &[]).is_ok());
        let err = tree(
            &[
                set[0],
                ("deployment.tier", "\"production\""),
                ("registry.mode", "\"consul\""),
                ("registry.endpoints", "[\"http://consul:8500\"]"),
            ],
            &[],
        )
        .service::<Section>()
        .unwrap_err();
        assert_eq!(paths(err), ["services.api_gateway.auth.dev_issue"]);
    }

    #[test]
    fn weak_token_secrets_are_detected() {
        for weak in [
            "short",
            "change-me-in-production-xxxxxxxxxxxxxxxx",
            "insecure-0123456789012345678901234567",
        ] {
            assert!(is_weak_token_secret(weak), "{weak}");
        }
        assert!(!is_weak_token_secret(
            "a-strong-shared-secret-with-more-than-32-bytes!"
        ));
    }
}
