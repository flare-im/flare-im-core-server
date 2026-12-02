//! # Access Gateway 配置
//!
//! 端口、网关设置与长连接加密 / 压缩配置的加载和解析。

use crate::application::handlers::{DeliveryWatchConfig, SyncPullRateLimitConfig};
use flare_im_core_contracts::tenant::normalize_tenant_id;
use flare_im_core_service_kit::config::{
    AccessGatewayServiceConfig, AuthProviderConfig, FlareAppConfig, RedisPoolConfig,
    TrustedTokenIssuerConfig,
};
use flare_im_core_service_kit::gateway::require_secure_token_secret;
use flare_im_core_service_kit::tenant_runtime::TenantAccessPolicy;
use flare_im_server_runtime::auth::AuthProviderMode;
use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, FlareError, Result};
use flare_im_transport::compression::CompressionAlgorithm;
use tracing::info;

// 端口配置模块
//
// 管理服务的端口分配和配置

/// 端口配置
#[derive(Debug, Clone)]
pub struct PortConfig {
    /// gRPC 端口（主端口，用于服务注册）
    pub grpc_port: u16,
    /// WebSocket 端口（自动计算：grpc_port - 2）
    pub ws_port: u16,
    /// QUIC 端口（自动计算：grpc_port - 1）
    pub quic_port: u16,
}

impl PortConfig {
    /// 从 gRPC 端口创建端口配置（当只指定了 gRPC 端口时）
    ///
    /// # 端口分配规则
    /// - WebSocket: grpc_port - 2
    /// - QUIC: grpc_port - 1
    /// - gRPC: grpc_port
    pub fn from_grpc_port(grpc_port: u16) -> Self {
        // 确保端口不会溢出
        let ws_port = grpc_port.saturating_sub(2);
        let quic_port = grpc_port.saturating_sub(1);

        Self {
            grpc_port,
            ws_port,
            quic_port,
        }
    }

    /// 从 WebSocket 端口创建端口配置（当指定了 FLARE_CORE_ACCESS_GATEWAY_PORT 环境变量时）
    ///
    /// # 端口分配规则
    /// - WebSocket: ws_port
    /// - QUIC: ws_port + 1
    /// - gRPC: grpc_port（需要单独指定）
    pub fn from_ws_port(ws_port: u16, grpc_port: u16) -> Self {
        let quic_port = ws_port.saturating_add(1);

        Self {
            grpc_port,
            ws_port,
            quic_port,
        }
    }

    /// 从环境变量或配置创建端口配置
    ///
    /// 优先级：
    /// 1. FLARE_CORE_ACCESS_GATEWAY_PORT + FLARE_CORE_ACCESS_GATEWAY_GRPC_PORT 环境变量（多网关部署场景）
    /// 2. FLARE_CORE_ACCESS_GATEWAY_GRPC_PORT 环境变量（只指定 gRPC 端口）
    /// 3. FLARE_CORE_ACCESS_GATEWAY_PORT 环境变量（FLARE_CORE_ACCESS_GATEWAY_PORT + 2 作为 gRPC 端口）
    /// 4. 配置中的端口 + 2（作为 gRPC 端口）
    pub fn from_env_or_config(config_port: u16) -> Self {
        let port = std::env::var("FLARE_CORE_ACCESS_GATEWAY_PORT").ok();
        let grpc_port = std::env::var("FLARE_CORE_ACCESS_GATEWAY_GRPC_PORT").ok();
        Self::from_values(config_port, port.as_deref(), grpc_port.as_deref())
    }

    fn from_values(config_port: u16, env_port: Option<&str>, env_grpc_port: Option<&str>) -> Self {
        // 检查是否同时指定了 FLARE_CORE_ACCESS_GATEWAY_PORT 和 FLARE_CORE_ACCESS_GATEWAY_GRPC_PORT（多网关部署场景）
        if let (Some(env_port), Some(env_grpc_port)) = (env_port, env_grpc_port)
            && let (Ok(ws_port), Ok(grpc_port)) =
                (env_port.parse::<u16>(), env_grpc_port.parse::<u16>())
        {
            info!(
                "使用环境变量 FLARE_CORE_ACCESS_GATEWAY_PORT={} 和 FLARE_CORE_ACCESS_GATEWAY_GRPC_PORT={}",
                ws_port, grpc_port
            );
            return Self::from_ws_port(ws_port, grpc_port);
        }

        // 只指定了 FLARE_CORE_ACCESS_GATEWAY_GRPC_PORT
        if let Some(env_grpc_port) = env_grpc_port
            && let Ok(port) = env_grpc_port.parse::<u16>()
        {
            info!(
                "使用环境变量 FLARE_CORE_ACCESS_GATEWAY_GRPC_PORT={} 作为 gRPC 端口",
                port
            );
            return Self::from_grpc_port(port);
        }

        // 只指定了 FLARE_CORE_ACCESS_GATEWAY_PORT
        if let Some(env_port) = env_port
            && let Ok(port) = env_port.parse::<u16>()
        {
            let grpc_port = port + 2;
            info!(
                "使用环境变量 FLARE_CORE_ACCESS_GATEWAY_PORT={}，gRPC 端口 = {} (FLARE_CORE_ACCESS_GATEWAY_PORT + 2)",
                port, grpc_port
            );
            return Self::from_ws_port(port, grpc_port);
        }

        // 默认：使用配置端口 + 2 作为 gRPC 端口
        let grpc_port = config_port + 2;
        Self::from_grpc_port(grpc_port)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_from_grpc_port() {
        let config = PortConfig::from_grpc_port(8080);
        assert_eq!(config.grpc_port, 8080);
        assert_eq!(config.ws_port, 8078);
        assert_eq!(config.quic_port, 8079);
    }

    #[test]
    fn test_from_ws_port() {
        let config = PortConfig::from_ws_port(8078, 8080);
        assert_eq!(config.grpc_port, 8080);
        assert_eq!(config.ws_port, 8078);
        assert_eq!(config.quic_port, 8079);
    }

    #[test]
    fn test_port_overflow() {
        let config = PortConfig::from_grpc_port(1);
        assert_eq!(config.grpc_port, 1);
        assert_eq!(config.ws_port, 0); // 防止溢出
        assert_eq!(config.quic_port, 0);
    }

    #[test]
    fn supervised_core_ports_match_edge_health_and_gateway_router() {
        let manifest: toml::Value =
            toml::from_str(include_str!("../../../../release/supervise-core.toml")).unwrap();
        let gateway = manifest["services"]
            .as_array()
            .unwrap()
            .iter()
            .find(|service| service["name"].as_str() == Some("signaling-gateway"))
            .unwrap();
        let port = gateway["environment"]["FLARE_CORE_ACCESS_GATEWAY_PORT"]
            .as_str()
            .unwrap();
        let grpc_port = gateway["environment"]["FLARE_CORE_ACCESS_GATEWAY_GRPC_PORT"]
            .as_str()
            .unwrap();
        let actual = PortConfig::from_values(60051, Some(port), Some(grpc_port));
        assert_eq!(actual.ws_port, 60051);
        assert_eq!(actual.quic_port, 60052);
        assert_eq!(actual.grpc_port, 60060);
        assert_eq!(gateway["tcp_health"].as_str(), Some("127.0.0.1:60051"));
        assert_eq!(
            flare_im_core_service_kit::discovery::STATIC_ACCESS_GATEWAY_GRPC_URI,
            format!("http://127.0.0.1:{}", actual.grpc_port)
        );
    }
}

// Access Gateway 配置
//
// 连接与稳定性相关项（max_connections、heartbeat、auth_timeout、send_timeout）对接 flare-im-transport
// ServerConfig，便于扩容连接数与调优消息收发稳定性；可通过环境变量覆盖。

#[derive(Debug, Clone)]
pub struct AccessGatewayConfig {
    pub signaling_service: String,
    pub route_service: Option<String>, // Route 服务（新增）
    pub message_service: String,
    pub push_service: String,
    pub default_svid: String,      // 默认 SVID（新增，默认 "svid.im"）
    pub use_route_service: bool,   // 是否使用 Route 服务（新增，默认 true）
    pub default_tenant_id: String, // 默认租户ID（新增，默认 "0"）
    /// Prometheus 指标端点。网关此前**注册了指标却从不暴露**：
    /// wire.rs 里只打了一句 "Prometheus metrics initialized" 日志，
    /// 没有像 ingest/orchestrator/storage-writer 那样起 serve_prometheus_metrics，
    /// 于是整个网关侧观测面（连接数、推送成功/失败/耗时）无处可读。
    pub metrics: flare_im_core_service_kit::metrics::MetricsEndpointConfig,
    pub auth_provider: AuthProviderConfig,
    pub token_secret: Option<String>,
    pub token_issuer: String,
    pub token_ttl_seconds: u64,
    pub trusted_token_issuers: Vec<TrustedTokenIssuerConfig>,
    pub token_store_redis_url: Option<String>,
    /// 撤销键空间的 namespace：**必须与 api-gateway 的 token_store profile 一致**，
    /// 否则两边读写不同 key，建连时查不到 api-gateway 写的撤销位。
    pub token_store_namespace: Option<String>,
    // ACK上报配置（使用 gRPC，无需 JetStream）
    pub use_ack_report: bool,
    // 跨地区网关路由配置
    pub gateway_id: Option<String>,
    pub region: Option<String>,
    /// 所在可用区（`FLARE_CORE_ACCESS_GATEWAY_ZONE` > `services.access_gateway.zone`），与 region 一起写进服务发现
    /// 实例元数据与网关租约。
    pub zone: Option<String>,
    /// 本网关所在的接入点 ID（`FLARE_CORE_ACCESS_GATEWAY_AP_ID`），在 CONNECT_ACK 里报给客户端（诊断用）；
    /// 没配置时不报。
    pub ap_id: Option<String>,
    // 压缩和加密配置
    pub compression_algorithm: Option<String>,
    pub enable_encryption: bool,
    pub encryption_key: Option<String>,

    // 连接与稳定性（对接 flare-im-transport ServerConfig，便于扩容与调优）
    /// 最大连接数，默认 50_000，可通过 FLARE_CORE_ACCESS_GATEWAY_MAX_CONNECTIONS 覆盖
    pub max_connections: usize,
    /// 连接空闲超时（秒），默认 300，flare-im-transport 用于清理长时间无活动的连接
    pub connection_timeout_secs: u64,
    /// 心跳间隔（秒），默认 30
    pub heartbeat_interval_secs: u64,
    /// 心跳超时（秒），默认 90，超过未收到 PING/PONG 或业务消息则断开
    pub heartbeat_timeout_secs: u64,
    /// 认证超时（秒），默认 30，连接建立后须在此时间内完成认证
    pub auth_timeout_secs: u64,
    /// 并发握手上限。flare-im-transport 默认 1024——它是**握手闸门**而不是连接总数：
    /// 同一时刻最多 N 个连接在做握手，握完即释放名额。网关此前从不设置它，
    /// 于是无论 fd 和 max_connections 调到多大，接入速率都被 1024 卡住
    /// （压测实测：fd 给到 30 万、max_connections 给到 25 万，网关持有的
    /// 连接数仍恒定在 1038 = 1024 + 基线）。
    pub max_handshake_concurrency: usize,
    /// 下行发送超时（秒），默认 10，单帧发送超过此时长则放弃并记录
    pub send_timeout_secs: u64,
    /// 同步拉取限流开关，默认开启
    pub sync_pull_rate_limit_enabled: bool,
    /// 单用户同步拉取令牌补充速率（requests/second）
    pub sync_pull_user_requests_per_second: u32,
    /// 单用户同步拉取突发容量
    pub sync_pull_user_burst: u32,
    /// 单租户同步拉取令牌补充速率（requests/second）
    pub sync_pull_tenant_requests_per_second: u32,
    /// 单租户同步拉取突发容量
    pub sync_pull_tenant_burst: u32,
    /// 未知租户（本地无投影）接入策略；默认宽松，生产开严格。
    pub tenant_policy: TenantAccessPolicy,
    /// 租户运行时投影库（`tenants` 表）；`None` = 不校验租户状态、配额回落全局。
    pub tenant_runtime_postgres_url: Option<String>,
    /// 前台连接等送达确认的期限（毫秒），默认 3000，可通过
    /// FLARE_CORE_ACCESS_GATEWAY_DELIVERY_ACK_ACTIVE_DEADLINE_MS 覆盖。到期没确认的可提示帧转给推送通道
    pub delivery_ack_active_deadline_ms: u64,
    /// 后台连接等送达确认的期限（毫秒），默认 1500，可通过
    /// FLARE_CORE_ACCESS_GATEWAY_DELIVERY_ACK_STANDBY_DEADLINE_MS 覆盖
    pub delivery_ack_standby_deadline_ms: u64,
    /// 确认超时后探活（PING）等回应的时限（毫秒），默认 5000，可通过
    /// FLARE_CORE_ACCESS_GATEWAY_DELIVERY_PROBE_TIMEOUT_MS 覆盖。到时没有 PONG 也没有送达确认就关闭连接
    pub delivery_probe_timeout_ms: u64,
}

impl AccessGatewayConfig {
    pub fn load(app: &FlareAppConfig) -> Result<Self> {
        let service = app.access_gateway_service();

        let token_profile: Option<RedisPoolConfig> = service
            .token_store
            .as_deref()
            .and_then(|name| app.redis_profile(name))
            .cloned();

        let upstream = upstream_section(&service);

        let auth_provider = resolve_auth_provider(&service)?;
        let token_secret = match auth_provider.mode {
            AuthProviderMode::CoreJwt => Some(require_secure_token_secret(
                "FLARE_CORE_ACCESS_GATEWAY_TOKEN_SECRET",
                service.token_secret.as_deref(),
                "services.access_gateway.token_secret",
            )?),
            AuthProviderMode::HttpHook => None,
        };

        let token_issuer = service
            .token_issuer
            .clone()
            .unwrap_or_else(|| "flare-im-core".to_string());

        let token_ttl_seconds = service.token_ttl_seconds.unwrap_or(3600);

        let trusted_token_issuers = service.trusted_token_issuers.clone();

        // ACK上报配置（使用 gRPC，默认开启）
        let use_ack_report = std::env::var("FLARE_CORE_ACCESS_GATEWAY_USE_ACK_REPORT")
            .ok()
            .and_then(|v| v.parse::<bool>().ok())
            .unwrap_or(true); // 默认开启

        let placement = placement_section(&service);

        // 压缩算法配置（支持环境变量覆盖）
        let compression_algorithm =
            std::env::var("FLARE_CORE_ACCESS_GATEWAY_COMPRESSION_ALGORITHM")
                .ok()
                .or_else(|| service.compression_algorithm.clone());

        // 加密配置（支持环境变量覆盖）
        let enable_encryption = std::env::var("FLARE_CORE_ACCESS_GATEWAY_ENABLE_ENCRYPTION")
            .ok()
            .and_then(|v| v.parse::<bool>().ok())
            .or(service.enable_encryption)
            .unwrap_or(false);

        let encryption_key = std::env::var("FLARE_CORE_ACCESS_GATEWAY_ENCRYPTION_KEY")
            .ok()
            .or_else(|| service.encryption_key.clone());

        let limits = connection_limits();
        let sync_pull = sync_pull_section(&service);

        let (tenant_policy, tenant_runtime_postgres_url) = tenant_section(app, &service)?;

        let (
            delivery_ack_active_deadline_ms,
            delivery_ack_standby_deadline_ms,
            delivery_probe_timeout_ms,
        ) = delivery_ack_millis();

        let metrics = metrics_endpoint();

        Ok(Self {
            metrics,
            signaling_service: upstream.signaling_service,
            route_service: upstream.route_service,
            message_service: upstream.message_service,
            push_service: upstream.push_service,
            default_svid: upstream.default_svid,
            use_route_service: upstream.use_route_service,
            default_tenant_id: upstream.default_tenant_id,
            auth_provider,
            token_secret,
            token_issuer,
            token_ttl_seconds,
            trusted_token_issuers,
            token_store_redis_url: token_profile.as_ref().map(|p| p.url.clone()),
            token_store_namespace: token_profile.as_ref().and_then(|p| p.namespace.clone()),
            use_ack_report,
            gateway_id: placement.gateway_id,
            region: placement.region,
            zone: placement.zone,
            ap_id: placement.ap_id,
            compression_algorithm,
            enable_encryption,
            encryption_key,
            max_connections: limits.max_connections,
            connection_timeout_secs: limits.connection_timeout_secs,
            heartbeat_interval_secs: limits.heartbeat_interval_secs,
            heartbeat_timeout_secs: limits.heartbeat_timeout_secs,
            auth_timeout_secs: limits.auth_timeout_secs,
            max_handshake_concurrency: limits.max_handshake_concurrency,
            send_timeout_secs: limits.send_timeout_secs,
            sync_pull_rate_limit_enabled: sync_pull.enabled,
            sync_pull_user_requests_per_second: sync_pull.user_requests_per_second,
            sync_pull_user_burst: sync_pull.user_burst,
            sync_pull_tenant_requests_per_second: sync_pull.tenant_requests_per_second,
            sync_pull_tenant_burst: sync_pull.tenant_burst,
            tenant_policy,
            tenant_runtime_postgres_url,
            delivery_ack_active_deadline_ms,
            delivery_ack_standby_deadline_ms,
            delivery_probe_timeout_ms,
        })
    }
}

impl AccessGatewayConfig {
    pub fn sync_pull_rate_limit_config(&self) -> SyncPullRateLimitConfig {
        SyncPullRateLimitConfig {
            enabled: self.sync_pull_rate_limit_enabled,
            user_requests_per_second: self.sync_pull_user_requests_per_second,
            user_burst: self.sync_pull_user_burst,
            tenant_requests_per_second: self.sync_pull_tenant_requests_per_second,
            tenant_burst: self.sync_pull_tenant_burst,
        }
    }

    pub fn delivery_watch_config(&self) -> DeliveryWatchConfig {
        use std::time::Duration;

        DeliveryWatchConfig {
            active_deadline: Duration::from_millis(self.delivery_ack_active_deadline_ms),
            standby_deadline: Duration::from_millis(self.delivery_ack_standby_deadline_ms),
            probe_timeout: Duration::from_millis(self.delivery_probe_timeout_ms),
        }
    }

    /// 本网关的稳定 ID（见 [`resolve_gateway_id`]），环境与主机名取自进程环境。
    pub fn resolve_gateway_id(&self, ws_port: u16) -> Result<String> {
        resolve_gateway_id(
            self.gateway_id.as_deref(),
            std::env::var("FLARE_CORE_ENV").ok().as_deref(),
            local_hostname().as_deref(),
            ws_port,
        )
    }
}

/// 网关 ID 是服务发现实例 ID、Online 会话里的 `gateway_id`、网关租约与连接索引的键。以前缺省时
/// 每次启动随机生成：进程一重启 ID 就变，旧 ID 名下的会话与注册项再也没人认领，只能等 TTL。
///
/// - 显式配置（`FLARE_CORE_ACCESS_GATEWAY_ID` / `services.access_gateway.gateway_id`）优先；
/// - `FLARE_CORE_ENV=production` 时必须显式配置，缺失拒绝启动——生产节点的 ID 应由编排给出（主机名 /
///   Pod 名），不能依赖进程环境碰巧有的主机名；
/// - 其余环境取 `gateway-{主机名}-{WS 端口}`：同一台机器、同一端口重启 ID 不变，一机多网关靠端口区分。
pub fn resolve_gateway_id(
    configured: Option<&str>,
    environment: Option<&str>,
    hostname: Option<&str>,
    ws_port: u16,
) -> Result<String> {
    if let Some(configured) = configured.map(str::trim).filter(|id| !id.is_empty()) {
        return Ok(configured.to_string());
    }
    if environment.is_some_and(|env| env.trim().eq_ignore_ascii_case("production")) {
        return Err(config_error(
            "FLARE_CORE_ACCESS_GATEWAY_ID (or services.access_gateway.gateway_id) is required when FLARE_CORE_ENV=production: \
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

/// 本机主机名：容器编排会设 `HOSTNAME`；Linux 主机上再读 `/etc/hostname`。都没有返回 `None`。
fn local_hostname() -> Option<String> {
    std::env::var("HOSTNAME")
        .ok()
        .and_then(non_empty)
        .or_else(|| {
            std::fs::read_to_string("/etc/hostname")
                .ok()
                .and_then(non_empty)
        })
}

fn resolve_auth_provider(service: &AccessGatewayServiceConfig) -> Result<AuthProviderConfig> {
    let mut auth = service.auth.clone();

    if let Ok(mode) = std::env::var("FLARE_CORE_ACCESS_GATEWAY_AUTH_MODE") {
        auth.mode = mode.parse::<AuthProviderMode>().map_err(|err| {
            config_error(format!(
                "invalid FLARE_CORE_ACCESS_GATEWAY_AUTH_MODE: {err}"
            ))
        })?;
    }
    if let Ok(hook_url) = std::env::var("FLARE_CORE_ACCESS_GATEWAY_AUTH_HOOK_URL") {
        auth.hook_url = non_empty(hook_url);
    }
    if let Ok(timeout_ms) = std::env::var("FLARE_CORE_ACCESS_GATEWAY_AUTH_HOOK_TIMEOUT_MS") {
        auth.hook_timeout_ms = timeout_ms.parse::<u64>().map_err(|err| {
            config_error(format!(
                "invalid FLARE_CORE_ACCESS_GATEWAY_AUTH_HOOK_TIMEOUT_MS: {err}"
            ))
        })?;
    }
    if let Ok(secret_header) = std::env::var("FLARE_CORE_ACCESS_GATEWAY_AUTH_HOOK_SECRET_HEADER") {
        auth.hook_secret_header = secret_header.trim().to_string();
    }
    if let Ok(secret) = std::env::var("FLARE_CORE_ACCESS_GATEWAY_AUTH_HOOK_SECRET") {
        auth.hook_secret = non_empty(secret);
    }

    check_auth_hook(auth)
}

/// 规整并校验验证钩子配置（环境变量覆盖之后）。
fn check_auth_hook(mut auth: AuthProviderConfig) -> Result<AuthProviderConfig> {
    // 配置文件里写空串等于没配，与环境变量一致；core_jwt 据此决定挂不挂钩子兜底层。
    auth.hook_url = auth.hook_url.and_then(non_empty);

    // 钩子会被用到就校验它的配置：http_hook 每枚令牌都问它，core_jwt 配了 hook_url 时
    // 本地验不过的令牌也会转问它。
    if auth.mode == AuthProviderMode::HttpHook || auth.hook_url.is_some() {
        let hook_url = auth.hook_url.as_deref().ok_or_else(|| {
            config_error(
                "services.access_gateway.auth.hook_url is required when auth.mode=http_hook",
            )
        })?;
        if !(hook_url.starts_with("http://") || hook_url.starts_with("https://")) {
            return Err(config_error(
                "services.access_gateway.auth.hook_url must be http:// or https://",
            ));
        }
        if auth.hook_timeout_ms == 0 {
            return Err(config_error(
                "services.access_gateway.auth.hook_timeout_ms cannot be 0",
            ));
        }
        if auth.hook_secret_header.trim().is_empty() {
            return Err(config_error(
                "services.access_gateway.auth.hook_secret_header cannot be empty",
            ));
        }
    }

    Ok(auth)
}

/// 下游服务名、默认 SVID / 租户与是否走 Route 服务。
struct UpstreamSection {
    signaling_service: String,
    route_service: Option<String>,
    message_service: String,
    push_service: String,
    default_svid: String,
    use_route_service: bool,
    default_tenant_id: String,
}

fn upstream_section(service: &AccessGatewayServiceConfig) -> UpstreamSection {
    // 使用服务注册发现获取服务名（必须配置）
    // 注意：服务名必须与注册中心中的服务类型一致（不带 flare- 前缀）
    let signaling_service = service
        .signaling_service
        .clone()
        .unwrap_or_else(|| "signaling-online".to_string());

    let message_service = service
        .message_service
        .clone()
        .unwrap_or_else(|| "message-orchestrator".to_string());

    let push_service = service
        .push_service
        .clone()
        .unwrap_or_else(|| "push-server".to_string());

    // Route 服务配置
    let route_service = service.route_service.clone();

    // 默认 SVID（新增）
    let default_svid = service
        .default_svid
        .clone()
        .or_else(|| std::env::var("FLARE_CORE_ACCESS_GATEWAY_DEFAULT_SVID").ok())
        .unwrap_or_else(|| "svid.im".to_string());

    // 默认租户ID（新增，默认 "0"）
    let default_tenant_id = std::env::var("FLARE_CORE_ACCESS_GATEWAY_DEFAULT_TENANT_ID")
        .ok()
        .map(normalize_tenant_id)
        .unwrap_or_else(|| "0".to_string());

    // 是否使用 Route 服务（新增，默认 true）
    let use_route_service = if let Some(use_route) =
        std::env::var("FLARE_CORE_ACCESS_GATEWAY_USE_ROUTE_SERVICE")
            .ok()
            .and_then(|v| v.parse::<bool>().ok())
    {
        use_route
    } else {
        service.use_route_service
    };

    UpstreamSection {
        signaling_service,
        route_service,
        message_service,
        push_service,
        default_svid,
        use_route_service,
        default_tenant_id,
    }
}

/// 跨地区网关路由：网关 ID、region、zone 与接入点 ID。
struct PlacementSection {
    gateway_id: Option<String>,
    region: Option<String>,
    zone: Option<String>,
    ap_id: Option<String>,
}

fn placement_section(service: &AccessGatewayServiceConfig) -> PlacementSection {
    // 跨地区网关路由配置
    let gateway_id = std::env::var("FLARE_CORE_ACCESS_GATEWAY_ID")
        .ok()
        .or_else(|| service.gateway_id.clone());

    let region = std::env::var("FLARE_CORE_ACCESS_GATEWAY_REGION")
        .ok()
        .or_else(|| service.region.clone());

    let zone = std::env::var("FLARE_CORE_ACCESS_GATEWAY_ZONE")
        .ok()
        .and_then(non_empty)
        .or_else(|| service.zone.clone().and_then(non_empty));

    let ap_id = std::env::var("FLARE_CORE_ACCESS_GATEWAY_AP_ID")
        .ok()
        .and_then(non_empty);

    PlacementSection {
        gateway_id,
        region,
        zone,
        ap_id,
    }
}

/// 连接与稳定性（对接 flare-im-transport ServerConfig），全部可经环境变量覆盖。
struct ConnectionLimits {
    max_connections: usize,
    connection_timeout_secs: u64,
    heartbeat_interval_secs: u64,
    heartbeat_timeout_secs: u64,
    auth_timeout_secs: u64,
    max_handshake_concurrency: usize,
    send_timeout_secs: u64,
}

fn connection_limits() -> ConnectionLimits {
    let max_connections = std::env::var("FLARE_CORE_ACCESS_GATEWAY_MAX_CONNECTIONS")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(50_000);
    let connection_timeout_secs =
        std::env::var("FLARE_CORE_ACCESS_GATEWAY_CONNECTION_TIMEOUT_SECS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(300);
    let heartbeat_interval_secs =
        std::env::var("FLARE_CORE_ACCESS_GATEWAY_HEARTBEAT_INTERVAL_SECS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(30);
    let heartbeat_timeout_secs = std::env::var("FLARE_CORE_ACCESS_GATEWAY_HEARTBEAT_TIMEOUT_SECS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(90);
    let auth_timeout_secs = std::env::var("FLARE_CORE_ACCESS_GATEWAY_AUTH_TIMEOUT_SECS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(30);
    // 默认从 flare-im-transport 的 1024 提到 16384：握手是短暂动作，闸门开大不会
    // 常驻占用资源，但闸门太小会直接封死接入速率上限。
    let max_handshake_concurrency =
        std::env::var("FLARE_CORE_ACCESS_GATEWAY_MAX_HANDSHAKE_CONCURRENCY")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(16384);
    let send_timeout_secs = std::env::var("FLARE_CORE_ACCESS_GATEWAY_SEND_TIMEOUT_SECS")
        .ok()
        .and_then(|v| v.parse::<u64>().ok())
        .unwrap_or(10);

    ConnectionLimits {
        max_connections,
        connection_timeout_secs,
        heartbeat_interval_secs,
        heartbeat_timeout_secs,
        auth_timeout_secs,
        max_handshake_concurrency,
        send_timeout_secs,
    }
}

/// 同步拉取限流：env > toml > 默认值。
fn sync_pull_section(service: &AccessGatewayServiceConfig) -> SyncPullRateLimitConfig {
    let sync_pull_defaults = SyncPullRateLimitConfig::default();
    let sync_pull_rate_limit_enabled =
        env_bool("FLARE_CORE_ACCESS_GATEWAY_SYNC_PULL_RATE_LIMIT_ENABLED")
            .or(service.sync_pull_rate_limit_enabled)
            .unwrap_or(sync_pull_defaults.enabled);
    let sync_pull_user_requests_per_second =
        env_u32("FLARE_CORE_ACCESS_GATEWAY_SYNC_PULL_USER_REQUESTS_PER_SECOND")
            .or(service.sync_pull_user_requests_per_second)
            .unwrap_or(sync_pull_defaults.user_requests_per_second);
    let sync_pull_user_burst = env_u32("FLARE_CORE_ACCESS_GATEWAY_SYNC_PULL_USER_BURST")
        .or(service.sync_pull_user_burst)
        .unwrap_or(sync_pull_defaults.user_burst);
    let sync_pull_tenant_requests_per_second =
        env_u32("FLARE_CORE_ACCESS_GATEWAY_SYNC_PULL_TENANT_REQUESTS_PER_SECOND")
            .or(service.sync_pull_tenant_requests_per_second)
            .unwrap_or(sync_pull_defaults.tenant_requests_per_second);
    let sync_pull_tenant_burst = env_u32("FLARE_CORE_ACCESS_GATEWAY_SYNC_PULL_TENANT_BURST")
        .or(service.sync_pull_tenant_burst)
        .unwrap_or(sync_pull_defaults.tenant_burst);
    SyncPullRateLimitConfig {
        enabled: sync_pull_rate_limit_enabled,
        user_requests_per_second: sync_pull_user_requests_per_second,
        user_burst: sync_pull_user_burst,
        tenant_requests_per_second: sync_pull_tenant_requests_per_second,
        tenant_burst: sync_pull_tenant_burst,
    }
}

/// 租户投影：策略 env > toml > lenient；库 env > toml profile > 无。
fn tenant_section(
    app: &FlareAppConfig,
    service: &AccessGatewayServiceConfig,
) -> Result<(TenantAccessPolicy, Option<String>)> {
    let tenant_policy = match TenantAccessPolicy::from_env("FLARE_CORE_ACCESS_GATEWAY_TENANT_POLICY")
        .map_err(config_error)?
    {
        Some(policy) => policy,
        None => match service.tenant_policy.as_deref() {
            Some(raw) => TenantAccessPolicy::parse(raw).ok_or_else(|| {
                config_error(format!(
                    "services.access_gateway.tenant_policy must be `lenient` or `strict`, got `{raw}`"
                ))
            })?,
            None => TenantAccessPolicy::default(),
        },
    };
    let tenant_runtime_postgres_url =
        std::env::var("FLARE_CORE_ACCESS_GATEWAY_TENANT_RUNTIME_POSTGRES_URL")
            .ok()
            .and_then(non_empty)
            .or_else(|| {
                service
                    .postgres
                    .as_deref()
                    .and_then(|name| app.postgres_profile(name))
                    .map(|profile| profile.url.clone())
            });
    if tenant_policy == TenantAccessPolicy::Strict && tenant_runtime_postgres_url.is_none() {
        return Err(config_error(
            "tenant_policy=strict requires a tenant runtime database (services.access_gateway.postgres or FLARE_CORE_ACCESS_GATEWAY_TENANT_RUNTIME_POSTGRES_URL)",
        ));
    }
    Ok((tenant_policy, tenant_runtime_postgres_url))
}

/// 送达确认期限与探活时限（毫秒）：0 没有意义（等于不等确认），按未配置处理。
fn delivery_ack_millis() -> (u64, u64, u64) {
    let delivery_watch_defaults = DeliveryWatchConfig::default();
    let delivery_ack_active_deadline_ms =
        env_positive_millis("FLARE_CORE_ACCESS_GATEWAY_DELIVERY_ACK_ACTIVE_DEADLINE_MS")
            .unwrap_or(delivery_watch_defaults.active_deadline.as_millis() as u64);
    let delivery_ack_standby_deadline_ms =
        env_positive_millis("FLARE_CORE_ACCESS_GATEWAY_DELIVERY_ACK_STANDBY_DEADLINE_MS")
            .unwrap_or(delivery_watch_defaults.standby_deadline.as_millis() as u64);
    let delivery_probe_timeout_ms =
        env_positive_millis("FLARE_CORE_ACCESS_GATEWAY_DELIVERY_PROBE_TIMEOUT_MS")
            .unwrap_or(delivery_watch_defaults.probe_timeout.as_millis() as u64);
    (
        delivery_ack_active_deadline_ms,
        delivery_ack_standby_deadline_ms,
        delivery_probe_timeout_ms,
    )
}

/// 指标端点：与 ingest/orchestrator/storage-writer 同一套约定
/// （*_METRICS_ENABLED / _ADDRESS / _PORT / _PATH），默认开启。
fn metrics_endpoint() -> flare_im_core_service_kit::metrics::MetricsEndpointConfig {
    let enabled = env_bool("FLARE_CORE_ACCESS_GATEWAY_METRICS_ENABLED").unwrap_or(true);
    let address = std::env::var("FLARE_CORE_ACCESS_GATEWAY_METRICS_ADDRESS")
        .unwrap_or_else(|_| "0.0.0.0".to_string());
    let port = std::env::var("FLARE_CORE_ACCESS_GATEWAY_METRICS_PORT")
        .ok()
        .and_then(|v| v.parse::<u16>().ok())
        .unwrap_or(19183);
    let path = std::env::var("FLARE_CORE_ACCESS_GATEWAY_METRICS_PATH")
        .unwrap_or_else(|_| "/metrics".to_string());
    let mut cfg = flare_im_core_service_kit::metrics::MetricsEndpointConfig::new(address, port)
        .with_path(path);
    cfg.enabled = enabled;
    cfg
}

fn non_empty(value: String) -> Option<String> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_string())
    }
}

fn env_bool(key: &str) -> Option<bool> {
    std::env::var(key).ok().and_then(|v| v.parse::<bool>().ok())
}

fn env_u32(key: &str) -> Option<u32> {
    std::env::var(key).ok().and_then(|v| v.parse::<u32>().ok())
}

/// 毫秒数配置：必须是正整数，其余（含 0、解析不了的）按未配置处理。
fn env_positive_millis(key: &str) -> Option<u64> {
    positive_millis(std::env::var(key).ok().as_deref())
}

fn positive_millis(raw: Option<&str>) -> Option<u64> {
    raw.and_then(|value| value.trim().parse::<u64>().ok())
        .filter(|millis| *millis > 0)
}

fn config_error(reason: impl Into<String>) -> FlareError {
    ErrorBuilder::new(ErrorCode::ConfigurationError, reason).build_error()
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
mod delivery_watch_config_tests {
    use super::*;

    #[test]
    fn deadline_overrides_must_be_positive_integers() {
        assert_eq!(positive_millis(Some(" 2500 ")), Some(2500));
        for raw in [None, Some(""), Some("0"), Some("-1"), Some("1.5s")] {
            assert_eq!(positive_millis(raw), None, "{raw:?}");
        }
    }

    /// 没配置时的三个时限：前台 3s、后台 1.5s、探活 5s。
    #[test]
    fn defaults_follow_the_delivery_watch_defaults() {
        let defaults = DeliveryWatchConfig::default();
        assert_eq!(defaults.active_deadline.as_millis(), 3000);
        assert_eq!(defaults.standby_deadline.as_millis(), 1500);
        assert_eq!(defaults.probe_timeout.as_millis(), 5000);
    }
}

#[cfg(test)]
mod gateway_id_tests {
    use super::*;

    /// 生产环境缺 FLARE_CORE_ACCESS_GATEWAY_ID 拒绝启动，大小写与空白不影响判定。
    #[test]
    fn production_without_gateway_id_refuses_to_start() {
        for environment in ["production", " Production ", "PRODUCTION"] {
            let error = resolve_gateway_id(None, Some(environment), Some("node-1"), 60051)
                .expect_err("production requires an explicit FLARE_CORE_ACCESS_GATEWAY_ID");
            assert_eq!(error.code(), Some(ErrorCode::ConfigurationError));
            assert!(
                error.reason().contains("FLARE_CORE_ACCESS_GATEWAY_ID"),
                "{error}"
            );
        }
        assert!(resolve_gateway_id(Some("  "), Some("production"), None, 60051).is_err());
    }

    #[test]
    fn an_explicit_gateway_id_wins_everywhere() {
        for environment in [None, Some("production"), Some("development")] {
            assert_eq!(
                resolve_gateway_id(Some(" gw-bj-1 "), environment, Some("host"), 60051).unwrap(),
                "gw-bj-1"
            );
        }
    }

    /// 非生产缺省值由主机名与 WS 端口决定：同机同端口重启不变，不再是随机数。
    #[test]
    fn non_production_default_is_stable_across_restarts() {
        let first = resolve_gateway_id(None, Some("development"), Some("dev-box"), 60051).unwrap();
        let again = resolve_gateway_id(None, None, Some("dev-box"), 60051).unwrap();
        assert_eq!(first, "gateway-dev-box-60051");
        assert_eq!(first, again);
        assert_ne!(
            first,
            resolve_gateway_id(None, None, Some("dev-box"), 60061).unwrap(),
            "two gateways on one host differ by port"
        );
        assert_eq!(
            resolve_gateway_id(None, None, Some("pod/name:1"), 1).unwrap(),
            "gateway-pod-name-1-1"
        );
        assert_eq!(
            resolve_gateway_id(None, None, None, 60051).unwrap(),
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
