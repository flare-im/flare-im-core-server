//! `services.signaling_gateway`：信令网关的私有段。
//!
//! 监听、令牌校验、应用投影、长连接限额与送达确认的设置；下层用的设置类型
//! （[`SyncPullRateLimitConfig`]、[`UplinkDataSettings`]、[`PushCacheSettings`]、[`BuildFloorSettings`]）
//! 定义在用到它们的那一层，这里只组合。

use std::net::{IpAddr, SocketAddr};

use crate::application::handlers::{
    DeliveryWatchConfig, PushCacheSettings, SyncPullRateLimitConfig, UplinkDataSettings,
};
use crate::infrastructure::adapters::build_floor_evictor::BuildFloorSettings;
use flare_im_core_service_kit::app_runtime::AppAccessPolicy;
use flare_im_core_service_kit::config::ServiceMetrics;
use flare_im_core_service_kit::gateway::is_weak_token_secret;
use flare_im_server_runtime::auth::{AuthProviderConfig, AuthProviderMode, TrustedIssuerConfig};
use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, FlareError, Result};
use flare_im_server_runtime_config::{
    ConfigError, ConfigTree, Nats, Postgres, Problems, Redis, Registry, ResourceRef, Secret,
    ServiceSection, Tier, Validate, ValidateContext, collect,
};
use flare_im_transport::compression::CompressionAlgorithm;
use serde::Deserialize;

/// 端口：gRPC 取 `listen`（注册进注册中心的那个），WebSocket 取 `ws_port`，QUIC 恒为 WS + 1。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PortConfig {
    /// gRPC 端口（主端口，用于服务注册）
    pub grpc_port: u16,
    pub ws_port: u16,
    pub quic_port: u16,
}

impl PortConfig {
    pub fn new(ws_port: u16, grpc_port: u16) -> Self {
        Self {
            ws_port,
            quic_port: ws_port.saturating_add(1),
            grpc_port,
        }
    }
}

/// 长连接鉴权（`[services.signaling_gateway.auth]`）。
///
/// - `core_jwt`：本地验 core JWT 与 `trusted_token_issuers`。配了 `hook_url` 时，本地验不过的令牌再转问
///   验证钩子，本地认得的不走网络（与 API 网关一致）；不配 `hook_url` 只做本地校验。
/// - `http_hook`：每枚令牌都交给验证钩子，`hook_url` 必填，不需要 `token_secret`。
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GatewayAuthSection {
    #[serde(default)]
    pub mode: AuthProviderMode,
    #[serde(default)]
    pub hook_url: Option<String>,
    #[serde(default = "default_hook_timeout_ms")]
    pub hook_timeout_ms: u64,
    #[serde(default = "default_hook_secret_header")]
    pub hook_secret_header: String,
    #[serde(default)]
    pub hook_secret: Option<Secret>,
}

impl Default for GatewayAuthSection {
    fn default() -> Self {
        Self {
            mode: AuthProviderMode::default(),
            hook_url: None,
            hook_timeout_ms: default_hook_timeout_ms(),
            hook_secret_header: default_hook_secret_header(),
            hook_secret: None,
        }
    }
}

fn default_hook_timeout_ms() -> u64 {
    AuthProviderConfig::default().hook_timeout_ms
}
fn default_hook_secret_header() -> String {
    AuthProviderConfig::default().hook_secret_header
}

/// 额外信任的 JWT 发行方（业务系统的登录 token）。
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TrustedTokenIssuer {
    pub issuer: String,
    pub secret: Secret,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SignalingGatewaySection {
    /// gRPC 监听，也是注册进注册中心、写进静态地址簿的地址；缺省 `0.0.0.0:<服务目录端口>`。
    /// WebSocket 与 QUIC 用同一个主机。
    #[serde(default)]
    pub listen: Option<SocketAddr>,
    /// 客户端 WebSocket 端口；QUIC 是它 + 1。
    #[serde(default = "default_ws_port")]
    pub ws_port: u16,
    /// Prometheus 出口，`/readyz` 也挂在这里。
    #[serde(default)]
    pub metrics: Option<ServiceMetrics>,

    #[serde(default)]
    pub auth: GatewayAuthSection,
    /// core_jwt 模式必填（至少 32 字节）。
    #[serde(default)]
    pub token_secret: Option<Secret>,
    #[serde(default = "default_token_issuer")]
    pub token_issuer: String,
    #[serde(default = "default_token_ttl_seconds")]
    pub token_ttl_seconds: u64,
    #[serde(default)]
    pub trusted_token_issuers: Vec<TrustedTokenIssuer>,
    /// 应用令牌公钥（本地验应用签发的终端用户令牌）；不配则不本地验。
    #[serde(default)]
    pub application_tokens: flare_im_core_service_kit::application_tokens::ApplicationTokenKeys,
    /// 令牌撤销、kick / notice 频道与构建分布所在的 Redis；不配则这几项都不启用。
    #[serde(default)]
    pub token_store: Option<ResourceRef<Redis>>,
    /// 撤销键空间与频道前缀：**必须与 api-gateway 的 token_store 一致**。
    #[serde(default = "default_token_store_namespace")]
    pub token_store_namespace: String,
    /// Online 会话库（网关租约与连接索引）；不配则不写租约。
    #[serde(default)]
    pub session_redis: Option<ResourceRef<Redis>>,

    /// 网关 ID：生产档位必填；其余取 `gateway-{实例名}-{WS 端口}`，重启不变。
    #[serde(default)]
    pub gateway_id: Option<String>,
    #[serde(default)]
    pub region: Option<String>,
    #[serde(default)]
    pub zone: Option<String>,
    /// 接入点 ID，在 CONNECT_ACK 里报给客户端（诊断用）。
    #[serde(default)]
    pub ap_id: Option<String>,
    /// 请求不带应用时用的应用。
    #[serde(default = "default_app_id")]
    pub default_app_id: String,

    /// none / gzip / zstd。
    #[serde(default)]
    pub compression_algorithm: Option<String>,
    #[serde(default)]
    pub enable_encryption: bool,
    /// 32 字节或 64 位 hex；启用加密时必填。
    #[serde(default)]
    pub encryption_key: Option<Secret>,

    #[serde(default = "default_max_connections")]
    pub max_connections: usize,
    /// 连接空闲超时（秒），flare-im-transport 清理长时间无活动的连接。
    #[serde(default = "default_connection_timeout_secs")]
    pub connection_timeout_secs: u64,
    #[serde(default = "default_heartbeat_interval_secs")]
    pub heartbeat_interval_secs: u64,
    /// 超过未收到 PING/PONG 或业务消息则断开。
    #[serde(default = "default_heartbeat_timeout_secs")]
    pub heartbeat_timeout_secs: u64,
    /// 连接建立后须在此时间内完成认证。
    #[serde(default = "default_auth_timeout_secs")]
    pub auth_timeout_secs: u64,
    /// 并发握手上限（握手闸门，不是连接总数）。flare-im-transport 默认 1024 会先于 fd 和 max_connections
    /// 成为接入瓶颈（压测实测连接数恒定在 1038），这里提到 16384。
    #[serde(default = "default_max_handshake_concurrency")]
    pub max_handshake_concurrency: usize,

    #[serde(default)]
    pub sync_pull: SyncPullRateLimitConfig,
    #[serde(default)]
    pub app_policy: AppAccessPolicy,
    /// 应用运行时投影库（`apps` 表）；不配则不校验应用状态、配额回落全局。
    #[serde(default)]
    pub postgres: Option<ResourceRef<Postgres>>,

    /// 前台连接等送达确认的期限（毫秒）；到期未确认的可提示帧交接给推送通道。
    #[serde(default = "default_delivery_ack_active_deadline_ms")]
    pub delivery_ack_active_deadline_ms: u64,
    /// 后台连接等送达确认的期限（毫秒）。
    #[serde(default = "default_delivery_ack_standby_deadline_ms")]
    pub delivery_ack_standby_deadline_ms: u64,
    /// 确认超时后探活的时限（毫秒），到时没有 PONG 也没有确认就关闭连接。
    #[serde(default = "default_delivery_probe_timeout_ms")]
    pub delivery_probe_timeout_ms: u64,

    #[serde(default)]
    pub uplink_data: UplinkDataSettings,
    #[serde(default)]
    pub push_cache: PushCacheSettings,
    #[serde(default)]
    pub build_floor: BuildFloorSettings,
    /// 应用配置通知触发的重读，每节点每秒上限。
    #[serde(default = "default_notice_refresh_rps_per_node")]
    pub notice_refresh_rps_per_node: u32,

    /// 用量预聚合上报的 NATS（`resources.nats.<name>`）；不配则不上报。
    #[serde(default)]
    pub usage_nats: Option<ResourceRef<Nats>>,
    #[serde(default)]
    pub usage_window_secs: Option<u64>,

    /// Cell 私钥：网关为 Online 登录与上行消息签内部上下文。
    #[serde(default = "default_internal_ctx_private_key")]
    pub internal_ctx_private_key: Secret,
    /// Cell 公钥：校验 GetUserConnections 的调用方；不配则只关这一个 RPC。
    #[serde(default)]
    pub internal_ctx_public_key: Option<Secret>,
}

fn default_ws_port() -> u16 {
    60051
}
fn default_token_issuer() -> String {
    "flare-im-core".into()
}
fn default_token_ttl_seconds() -> u64 {
    3600
}
fn default_token_store_namespace() -> String {
    "flare:token".into()
}
fn default_app_id() -> String {
    crate::domain::DEFAULT_APP_ID.into()
}
fn default_max_connections() -> usize {
    50_000
}
fn default_connection_timeout_secs() -> u64 {
    300
}
fn default_heartbeat_interval_secs() -> u64 {
    30
}
fn default_heartbeat_timeout_secs() -> u64 {
    90
}
fn default_auth_timeout_secs() -> u64 {
    30
}
fn default_max_handshake_concurrency() -> usize {
    16384
}
fn default_delivery_ack_active_deadline_ms() -> u64 {
    DeliveryWatchConfig::default().active_deadline.as_millis() as u64
}
fn default_delivery_ack_standby_deadline_ms() -> u64 {
    DeliveryWatchConfig::default().standby_deadline.as_millis() as u64
}
fn default_delivery_probe_timeout_ms() -> u64 {
    DeliveryWatchConfig::default().probe_timeout.as_millis() as u64
}
fn default_notice_refresh_rps_per_node() -> u32 {
    crate::infrastructure::adapters::notice_subscriber_redis::DEFAULT_REFRESH_RPS_PER_NODE
}
fn default_internal_ctx_private_key() -> Secret {
    Secret::env_default("FLARE_CORE_INTERNAL_CTX_PRIVATE_KEY")
}

impl ServiceSection for SignalingGatewaySection {
    const KEY: &'static str = "signaling_gateway";
}

impl Validate for SignalingGatewaySection {
    fn validate(&self, cx: &ValidateContext<'_>, out: &mut Problems) {
        out.nested("application_tokens", &self.application_tokens, cx);
        if self.auth.mode == AuthProviderMode::CoreJwt && self.token_secret.is_none() {
            out.push("token_secret", "required when auth.mode = core_jwt");
        }
        if self.enable_encryption && self.encryption_key.is_none() {
            out.push("encryption_key", "required when enable_encryption = true");
        }
        if self.app_policy == AppAccessPolicy::Strict && self.postgres.is_none() {
            out.push(
                "app_policy",
                "strict requires postgres (the app runtime database)",
            );
        }
        for (key, value) in [
            (
                "delivery_ack_active_deadline_ms",
                self.delivery_ack_active_deadline_ms,
            ),
            (
                "delivery_ack_standby_deadline_ms",
                self.delivery_ack_standby_deadline_ms,
            ),
            ("delivery_probe_timeout_ms", self.delivery_probe_timeout_ms),
        ] {
            if value == 0 {
                out.push(key, "must be positive");
            }
        }
        if self
            .listen
            .is_some_and(|l| l.port() == self.ws_port || l.port() == self.ws_port.wrapping_add(1))
        {
            out.push(
                "listen",
                "the gRPC port must differ from ws_port and ws_port + 1 (QUIC)",
            );
        }
        if self.notice_refresh_rps_per_node == 0 {
            out.push("notice_refresh_rps_per_node", "must be positive");
        }
        if self.token_store_namespace.trim().is_empty() {
            out.push("token_store_namespace", "must not be empty");
        }
    }
}

/// 加载好的网关配置：私有段加上解析出来的资源、密钥与端口。
pub struct SignalingGatewayConfig {
    pub service: SignalingGatewaySection,
    pub registry: Registry,
    pub host: IpAddr,
    pub ports: PortConfig,
    /// 生产档位：网关 ID 必须显式配置（见 [`resolve_gateway_id`]）。
    pub production: bool,
    /// `deployment.instance_id`（默认 `HOSTNAME`），否则 `/etc/hostname`。
    pub instance_name: Option<String>,
    pub auth_provider: AuthProviderConfig,
    /// core_jwt 模式下的令牌密钥（已过强度检查）。
    pub token_secret: Option<String>,
    pub trusted_token_issuers: Vec<TrustedIssuerConfig>,
    pub token_store_redis_url: Option<String>,
    pub session_redis_url: Option<String>,
    /// `service.postgres` 的连接串与连接数上限。
    pub app_runtime_postgres: Option<(String, u32)>,
    pub usage_nats_url: Option<String>,
    pub metrics: flare_im_core_service_kit::metrics::MetricsEndpointConfig,
}

impl SignalingGatewayConfig {
    pub fn load(tree: &ConfigTree) -> std::result::Result<Self, ConfigError> {
        collect(|p| {
            let service: SignalingGatewaySection = p.take(tree.service())?;
            let redis_url = |p: &mut Problems, r: &Option<ResourceRef<Redis>>| match r {
                Some(r) => p
                    .take(tree.resource(r))
                    .map(|s| Some(s.url.expose().to_string())),
                None => Some(None),
            };
            let token_store_redis_url = redis_url(p, &service.token_store);
            let session_redis_url = redis_url(p, &service.session_redis);
            let app_runtime_postgres = match &service.postgres {
                Some(r) => p
                    .take(tree.resource(r))
                    .map(|s| Some((s.url.expose().to_string(), s.max_connections))),
                None => Some(None),
            };
            let usage_nats_url = match &service.usage_nats {
                Some(r) => p
                    .take(tree.resource(r))
                    .map(|s| Some(s.url.expose().to_string())),
                None => Some(None),
            };
            let auth_provider = p.take(auth_provider(&service.auth));
            let token_secret = p.take(token_secret(&service));

            let listen = service
                .listen
                .unwrap_or_else(|| tree.default_listen::<SignalingGatewaySection>());
            let ports = PortConfig::new(service.ws_port, listen.port());
            let deployment = &tree.runtime().deployment;
            Some(Self {
                registry: tree.runtime().registry.clone(),
                host: listen.ip(),
                ports,
                production: deployment.tier == Tier::Production,
                instance_name: deployment.instance_id.clone().or_else(etc_hostname),
                auth_provider: auth_provider?,
                token_secret: token_secret?,
                trusted_token_issuers: service
                    .trusted_token_issuers
                    .iter()
                    .map(|t| TrustedIssuerConfig {
                        issuer: t.issuer.clone(),
                        secret: t.secret.expose().to_string(),
                    })
                    .collect(),
                token_store_redis_url: token_store_redis_url?,
                session_redis_url: session_redis_url?,
                app_runtime_postgres: app_runtime_postgres?,
                usage_nats_url: usage_nats_url?,
                metrics: flare_im_core_service_kit::metrics::MetricsEndpointConfig::from_metrics(
                    service.metrics.as_ref(),
                ),
                service,
            })
        })
    }

    pub fn sync_pull_rate_limit_config(&self) -> SyncPullRateLimitConfig {
        self.service.sync_pull.clone()
    }

    pub fn delivery_watch_config(&self) -> DeliveryWatchConfig {
        use std::time::Duration;
        DeliveryWatchConfig {
            active_deadline: Duration::from_millis(self.service.delivery_ack_active_deadline_ms),
            standby_deadline: Duration::from_millis(self.service.delivery_ack_standby_deadline_ms),
            probe_timeout: Duration::from_millis(self.service.delivery_probe_timeout_ms),
        }
    }

    /// 本网关的稳定 ID：生产档位缺 `gateway_id` 是启动错误（每节点的值由部署覆盖注入，示例文件里没有）。
    pub fn gateway_id(&self) -> Result<String> {
        resolve_gateway_id(
            self.service.gateway_id.as_deref(),
            self.production,
            self.instance_name.as_deref(),
            self.ports.ws_port,
        )
    }

    /// `host:port` 的 gRPC 监听地址。
    pub fn grpc_addr(&self) -> SocketAddr {
        SocketAddr::new(self.host, self.ports.grpc_port)
    }
}

fn problem(path: &str, message: impl Into<String>) -> ConfigError {
    flare_im_core_service_kit::config::problem(
        format!("services.{}.{path}", SignalingGatewaySection::KEY),
        message,
    )
}

fn auth_provider(
    auth: &GatewayAuthSection,
) -> std::result::Result<AuthProviderConfig, ConfigError> {
    check_auth_hook(AuthProviderConfig {
        mode: auth.mode,
        hook_url: auth.hook_url.clone(),
        hook_timeout_ms: auth.hook_timeout_ms,
        hook_secret_header: auth.hook_secret_header.trim().to_string(),
        hook_secret: auth.hook_secret.as_ref().map(|s| s.expose().to_string()),
        ..AuthProviderConfig::default()
    })
    .map_err(|e| problem("auth", e.reason()))
}

/// core_jwt 下的令牌密钥要过强度检查（至少 32 字节、不是已知占位值）。
fn token_secret(
    service: &SignalingGatewaySection,
) -> std::result::Result<Option<String>, ConfigError> {
    match (service.auth.mode, &service.token_secret) {
        (AuthProviderMode::CoreJwt, Some(secret)) if is_weak_token_secret(secret.expose()) => {
            Err(problem(
                "token_secret",
                format!(
                    "{} is weak or a known development placeholder; use a random secret of at least 32 bytes",
                    secret.reference()
                ),
            ))
        }
        (AuthProviderMode::CoreJwt, Some(secret)) => Ok(Some(secret.expose().trim().to_string())),
        _ => Ok(None),
    }
}

/// 网关 ID 是服务发现实例 ID、Online 会话里的 `gateway_id`、网关租约与连接索引的键。以前缺省时
/// 每次启动随机生成：进程一重启 ID 就变，旧 ID 名下的会话与注册项再也没人认领，只能等 TTL。
///
/// - 显式配置（`services.signaling_gateway.gateway_id`）优先；
/// - 生产档位必须显式配置，缺失拒绝启动——生产节点的 ID 应由编排给出（主机名 / Pod 名），不能依赖
///   进程环境碰巧有的主机名；
/// - 其余档位取 `gateway-{实例名}-{WS 端口}`：同一台机器、同一端口重启 ID 不变，一机多网关靠端口区分。
pub fn resolve_gateway_id(
    configured: Option<&str>,
    production: bool,
    hostname: Option<&str>,
    ws_port: u16,
) -> Result<String> {
    if let Some(configured) = configured.map(str::trim).filter(|id| !id.is_empty()) {
        return Ok(configured.to_string());
    }
    if production {
        return Err(config_error(
            "services.signaling_gateway.gateway_id is required in production: \
             set it to a stable per-node name such as the host or Pod name",
        ));
    }
    let host = hostname
        .map(sanitize_gateway_id_part)
        .filter(|host| !host.is_empty())
        .unwrap_or_else(|| "localhost".to_string());
    Ok(format!("gateway-{host}-{ws_port}"))
}

/// 主机名只保留字母数字、`-`、`.`、`_`，其余替换为 `-`：它会进 Redis 键名与服务发现实例 ID。
fn sanitize_gateway_id_part(raw: &str) -> String {
    raw.trim()
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || matches!(ch, '-' | '.' | '_') {
                ch
            } else {
                '-'
            }
        })
        .collect()
}

/// `deployment.instance_id`（默认 `HOSTNAME`）缺省时，Linux 主机上读 `/etc/hostname`。
fn etc_hostname() -> Option<String> {
    std::fs::read_to_string("/etc/hostname")
        .ok()
        .and_then(non_empty)
}

/// 规整并校验验证钩子配置。
fn check_auth_hook(mut auth: AuthProviderConfig) -> Result<AuthProviderConfig> {
    // 配置文件里写空串等于没配，core_jwt 据此决定挂不挂钩子兜底层。
    auth.hook_url = auth.hook_url.and_then(non_empty);

    // 钩子会被用到就校验它的配置：http_hook 每枚令牌都问它，core_jwt 配了 hook_url 时
    // 本地验不过的令牌也会转问它。
    if auth.mode == AuthProviderMode::HttpHook || auth.hook_url.is_some() {
        let hook_url = auth.hook_url.as_deref().ok_or_else(|| {
            config_error(
                "services.signaling_gateway.auth.hook_url is required when auth.mode=http_hook",
            )
        })?;
        if !(hook_url.starts_with("http://") || hook_url.starts_with("https://")) {
            return Err(config_error(
                "services.signaling_gateway.auth.hook_url must be http:// or https://",
            ));
        }
        if auth.hook_timeout_ms == 0 {
            return Err(config_error(
                "services.signaling_gateway.auth.hook_timeout_ms cannot be 0",
            ));
        }
        if auth.hook_secret_header.trim().is_empty() {
            return Err(config_error(
                "services.signaling_gateway.auth.hook_secret_header cannot be empty",
            ));
        }
    }

    Ok(auth)
}

fn non_empty(value: String) -> Option<String> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_string())
    }
}

fn config_error(reason: impl Into<String>) -> FlareError {
    ErrorBuilder::new(ErrorCode::ConfigurationError, reason).build_error()
}

#[cfg(test)]
mod port_tests {
    use super::*;

    #[test]
    fn quic_follows_the_websocket_port() {
        assert_eq!(
            PortConfig::new(60051, 60060),
            PortConfig {
                ws_port: 60051,
                quic_port: 60052,
                grpc_port: 60060
            }
        );
        assert_eq!(PortConfig::new(u16::MAX, 60060).quic_port, u16::MAX);
    }
}

#[cfg(test)]
mod auth_hook_tests {
    use super::*;

    fn auth(mode: AuthProviderMode, hook_url: Option<&str>) -> AuthProviderConfig {
        AuthProviderConfig {
            mode,
            hook_url: hook_url.map(str::to_string),
            ..Default::default()
        }
    }

    /// core_jwt 配了钩子就按钩子的规矩校验；没配或写空串都按没配处理。
    #[test]
    fn core_jwt_hook_is_checked_only_when_configured() {
        let checked = check_auth_hook(auth(
            AuthProviderMode::CoreJwt,
            Some(" http://auth-hook:8080/validate "),
        ))
        .unwrap();
        assert_eq!(
            checked.hook_url.as_deref(),
            Some("http://auth-hook:8080/validate")
        );
        for hook_url in [None, Some(""), Some("   ")] {
            let checked = check_auth_hook(auth(AuthProviderMode::CoreJwt, hook_url)).unwrap();
            assert_eq!(checked.hook_url, None, "{hook_url:?}");
        }

        let err =
            check_auth_hook(auth(AuthProviderMode::CoreJwt, Some("auth-hook:8080"))).unwrap_err();
        assert!(err.reason().contains("must be http"), "{err}");
        let mut zero_timeout = auth(AuthProviderMode::CoreJwt, Some("http://auth-hook/validate"));
        zero_timeout.hook_timeout_ms = 0;
        assert!(check_auth_hook(zero_timeout).is_err());
    }

    #[test]
    fn http_hook_still_requires_a_hook_url() {
        for hook_url in [None, Some("  ")] {
            let err = check_auth_hook(auth(AuthProviderMode::HttpHook, hook_url)).unwrap_err();
            assert!(err.reason().contains("required"), "{err}");
        }
        assert!(
            check_auth_hook(auth(
                AuthProviderMode::HttpHook,
                Some("https://auth-hook/validate")
            ))
            .is_ok()
        );
    }
}

#[cfg(test)]
mod gateway_id_tests {
    use super::*;

    /// 生产档位缺 gateway_id 拒绝启动。
    #[test]
    fn production_without_gateway_id_refuses_to_start() {
        let error = resolve_gateway_id(None, true, Some("node-1"), 60051)
            .expect_err("production requires an explicit gateway_id");
        assert_eq!(error.code(), Some(ErrorCode::ConfigurationError));
        assert!(error.reason().contains("gateway_id"), "{error}");
        assert!(resolve_gateway_id(Some("  "), true, None, 60051).is_err());
    }

    #[test]
    fn an_explicit_gateway_id_wins_everywhere() {
        for production in [false, true] {
            assert_eq!(
                resolve_gateway_id(Some(" gw-bj-1 "), production, Some("host"), 60051).unwrap(),
                "gw-bj-1"
            );
        }
    }

    /// 非生产缺省值由主机名与 WS 端口决定：同机同端口重启不变，不再是随机数。
    #[test]
    fn non_production_default_is_stable_across_restarts() {
        let first = resolve_gateway_id(None, false, Some("dev-box"), 60051).unwrap();
        let again = resolve_gateway_id(None, false, Some("dev-box"), 60051).unwrap();
        assert_eq!(first, "gateway-dev-box-60051");
        assert_eq!(first, again);
        assert_ne!(
            first,
            resolve_gateway_id(None, false, Some("dev-box"), 60061).unwrap(),
            "two gateways on one host differ by port"
        );
        assert_eq!(
            resolve_gateway_id(None, false, Some("pod/name:1"), 1).unwrap(),
            "gateway-pod-name-1-1"
        );
        assert_eq!(
            resolve_gateway_id(None, false, None, 60051).unwrap(),
            "gateway-localhost-60051"
        );
    }
}

// 配置解析和设置

/// 加密配置
pub struct EncryptionConfig {
    pub enabled: bool,
}

/// 解析压缩算法
pub fn parse_compression_algorithm(algorithm: Option<&str>) -> CompressionAlgorithm {
    let result = match algorithm {
        Some("gzip") => CompressionAlgorithm::Gzip,
        Some("zstd") => CompressionAlgorithm::Zstd,
        Some("none") | Some("") | None => CompressionAlgorithm::None,
        Some(other) => {
            tracing::warn!(algorithm = %other, "Unknown compression algorithm, using None");
            CompressionAlgorithm::None
        }
    };

    tracing::debug!(algorithm = ?algorithm, parsed = ?result, "Parsed compression algorithm");
    result
}

/// 配置加密（如果启用）
pub async fn setup_encryption_config(
    enable_encryption: bool,
    encryption_key: Option<&str>,
) -> EncryptionConfig {
    if !enable_encryption {
        return EncryptionConfig { enabled: false };
    }

    use flare_im_transport::encryption::{self, Aes256GcmEncryptor};
    use tracing::{info, warn};

    // 解析加密密钥（32字节）
    let key_bytes = encryption_key.and_then(|key| {
        if key.len() == 32 {
            // 直接32字符的字符串
            Some(key.as_bytes().to_vec())
        } else if key.len() == 64 {
            // hex 编码的 64 字符字符串（32字节）
            (0..32)
                .try_fold(Vec::new(), |mut acc, i| {
                    u8::from_str_radix(&key[i * 2..i * 2 + 2], 16).map(|b| {
                        acc.push(b);
                        acc
                    })
                })
                .ok()
        } else {
            None
        }
    });

    let encryption_key = key_bytes.unwrap_or_else(|| {
        warn!("Encryption key not set or invalid (expected 32 bytes or 64 hex chars), using default key (NOT SECURE FOR PRODUCTION)");
        b"01234567890123456789012345678901".to_vec() // 32 bytes for AES-256
    });

    match Aes256GcmEncryptor::new(&encryption_key) {
        Ok(encryptor) => {
            encryption::register_custom(std::sync::Arc::new(encryptor));
            info!("AES-256-GCM encryption enabled with custom key");
            EncryptionConfig { enabled: true }
        }
        Err(e) => {
            warn!(error = %e, "Failed to initialize encryption, disabled");
            EncryptionConfig { enabled: false }
        }
    }
}
