//! 统一 gRPC 通道解析：`http(s)://` 静态懒连接 + `discovery://<service_name>` 注册中心发现。
//!
//! 基于 [`flare_im_server_runtime::transport`](flare_im_server_runtime::discovery) 的 [`ServiceClient`]（P2C + Channel 缓存）。

use std::sync::Arc;
use std::time::Duration;

use super::{ConsulAgent, ServiceClient};
use dashmap::DashMap;
use hyper_util::client::legacy::connect::HttpConnector;
use hyper_util::rt::TokioIo;
use tokio::net::TcpStream;
use tokio::sync::Mutex;
use tonic::codegen::http::Uri;
use tonic::transport::{Channel, Endpoint};
use tower::Service;

use super::RegistryView;
use super::create_discover_from_registry_config;
use crate::RegistryConfig;
use crate::service_names::service_names::{
    ACCESS_GATEWAY, ADMIN_GATEWAY, API_GATEWAY, CONVERSATION, MEDIA, MESSAGE_INGEST, ORCHESTRATOR,
    SIGNALING_ONLINE, SIGNALING_ROUTE, STORAGE_READER, SYNC_ORCHESTRATOR,
};

/// 注册中心路由前缀，与 capability `PluginRouteBook` 一致。
pub const DISCOVERY_ROUTE_PREFIX: &str = "discovery://";

/// Same-Cell Access Gateway gRPC listener, not its public WS/QUIC edge port.
pub const STATIC_ACCESS_GATEWAY_GRPC_URI: &str = "http://127.0.0.1:60060";

/// 单 Cell 默认静态 gRPC 地址；Access Gateway 必须指向内部 gRPC 而非 WS 端口。
pub fn default_static_grpc_fallback(service_name: &str) -> &'static str {
    match service_name {
        CONVERSATION => "http://127.0.0.1:50090",
        SIGNALING_ONLINE => "http://127.0.0.1:50061",
        SIGNALING_ROUTE => "http://127.0.0.1:50062",
        MESSAGE_INGEST => "http://127.0.0.1:50182",
        ORCHESTRATOR => "http://127.0.0.1:50181",
        STORAGE_READER => "http://127.0.0.1:60083",
        SYNC_ORCHESTRATOR => "http://127.0.0.1:60084",
        MEDIA => "http://127.0.0.1:60081",
        ACCESS_GATEWAY => STATIC_ACCESS_GATEWAY_GRPC_URI,
        API_GATEWAY => "http://127.0.0.1:50050",
        ADMIN_GATEWAY => "http://127.0.0.1:50051",
        _ => "http://127.0.0.1:65535",
    }
}

/// 发现解析超时（与 capability 插件调用对齐）。
pub const DISCOVERY_CHANNEL_TIMEOUT: Duration = Duration::from_secs(10);

/// 同一路由两次丢弃之间至少隔这么久：故障期间每个调用都失败，不必每次都重建通道或发现客户端。
pub const ROUTE_FORGET_INTERVAL: Duration = Duration::from_secs(1);

/// 缓存里的静态通道，连同建它的那个运行时上的一个标记任务。
///
/// tonic 通道的连接由建通道时所在运行时上的 worker 任务驱动。那个运行时关闭后，经这条通道的每次
/// 调用都在发出前失败（`Service was not ready`，状态不带传输层 source，
/// [`GrpcChannelResolver::invalidate_static_channel_on_transport_failure`] 不会丢弃它），缓存却一直把它交出去。标记任务与
/// worker 同在那个运行时上、随它一起被丢弃：查缓存时标记已不在，就在调用方的运行时上为该地址新建
/// 通道。条目被移除或替换时标记任务随之结束。
struct CachedStaticChannel {
    channel: Channel,
    runtime_alive: tokio::sync::oneshot::Sender<()>,
}

impl CachedStaticChannel {
    /// 须在运行时内调用（同 [`connect_static_channel_lazy`]）。
    fn new(channel: Channel) -> Self {
        let (runtime_alive, marker) = tokio::sync::oneshot::channel::<()>();
        tokio::spawn(async move {
            let _ = marker.await;
        });
        Self {
            channel,
            runtime_alive,
        }
    }

    fn usable(&self) -> bool {
        !self.runtime_alive.is_closed()
    }
}

/// `discovery://policy-hook` → `policy-hook`
pub fn discovery_route_authority(service_name: &str) -> String {
    format!("{DISCOVERY_ROUTE_PREFIX}{service_name}")
}

pub fn is_discovery_route_authority(authority: &str) -> bool {
    authority.starts_with(DISCOVERY_ROUTE_PREFIX)
}

pub fn service_name_from_discovery_route(authority: &str) -> Option<&str> {
    authority
        .strip_prefix(DISCOVERY_ROUTE_PREFIX)
        .filter(|s| !s.trim().is_empty())
}

/// Plugin authorities come from the authorized deployment projection. This cache is separate
/// from internal service discovery, where explicit plaintext routes can be configured.
pub struct PluginChannels {
    ca: Option<tonic::transport::Certificate>,
    allow_insecure_local: bool,
    channels: moka::sync::Cache<String, Arc<CachedStaticChannel>>,
}

impl PluginChannels {
    pub fn new(ca_pem: Option<Vec<u8>>, allow_insecure_local: bool) -> Self {
        // Feature unification can enable more than one rustls provider in this process.
        if rustls::crypto::CryptoProvider::get_default().is_none() {
            #[allow(deprecated, reason = "uses tonic’s configured ring TLS backend")]
            let _ = rustls::crypto::ring::default_provider().install_default();
        }
        Self {
            ca: ca_pem.map(tonic::transport::Certificate::from_pem),
            allow_insecure_local,
            channels: moka::sync::Cache::builder()
                .max_capacity(10_000)
                .time_to_idle(Duration::from_secs(600))
                .build(),
        }
    }

    pub fn resolve(&self, authority: &str) -> Result<Channel, String> {
        if let Some(cached) = self.channels.get(authority)
            && cached.usable()
        {
            return Ok(cached.channel.clone());
        }
        let uri: Uri = authority.parse().map_err(|_| "invalid plugin authority")?;
        let host = uri.host().ok_or("plugin authority must have a host")?;
        let loopback = host
            .trim_matches(['[', ']'])
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback());
        if !matches!(uri.path(), "" | "/")
            || uri.query().is_some()
            || uri.authority().is_some_and(|a| a.as_str().contains('@'))
        {
            return Err("plugin address must be an origin".into());
        }
        let policy = StaticChannelPolicy::DEFAULT;
        let endpoint = static_grpc_endpoint(authority, policy)?;
        let endpoint = match uri.scheme_str() {
            Some("https") => {
                let ca = self
                    .ca
                    .as_ref()
                    .ok_or("plugin TLS trust root is not configured")?;
                endpoint
                    .tls_config(tonic::transport::ClientTlsConfig::new().ca_certificate(ca.clone()))
                    .map_err(|_| "invalid plugin TLS configuration")?
            }
            Some("http") if self.allow_insecure_local && loopback => endpoint,
            _ => return Err("plugin origin must use https".into()),
        };
        let channel = endpoint.connect_with_connector_lazy(static_http_connector(policy));
        self.channels.insert(
            authority.to_owned(),
            Arc::new(CachedStaticChannel::new(channel.clone())),
        );
        Ok(channel)
    }
}

/// 静态地址通道的连接策略。
///
/// 静态地址背后的实例会换地址（容器重启后拿到新 IP，名字不变）。懒连接的通道在对端消失后
/// 重连：若这次建连落在已经不存在的旧地址上而又没有上限，通道会一直停在「连接中」，期间
/// 每个调用都只能等满调用方自己的超时（W6-S2：业务 Hook 服务重启后 PreSend Hook 卡了约 66 s）。
/// 因此一次建连（名字解析加 TCP 握手）有上限，失败后下一次调用重新解析名字；已建立的连接
/// 用 HTTP/2 ping 探活，对端不再应答时断开重连，而不是等 TCP 自己超时。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StaticChannelPolicy {
    /// 一次建连的上限，覆盖名字解析与 TCP 握手。
    pub connect_timeout: Duration,
    /// HTTP/2 ping 间隔（空闲时也发）。
    pub keepalive_interval: Duration,
    /// ping 未被确认即判连接失效的时间。
    pub keepalive_timeout: Duration,
    /// TCP keepalive 空闲时间。
    pub tcp_keepalive: Duration,
}

impl StaticChannelPolicy {
    pub const DEFAULT: Self = Self {
        connect_timeout: Duration::from_secs(2),
        keepalive_interval: Duration::from_secs(10),
        keepalive_timeout: Duration::from_secs(5),
        tcp_keepalive: Duration::from_secs(30),
    };
}

impl Default for StaticChannelPolicy {
    fn default() -> Self {
        Self::DEFAULT
    }
}

/// 按 [`StaticChannelPolicy`] 配好的静态 [`Endpoint`]（`http://` 或 `https://`）。
pub fn static_grpc_endpoint(uri: &str, policy: StaticChannelPolicy) -> Result<Endpoint, String> {
    if !(uri.starts_with("http://") || uri.starts_with("https://")) {
        return Err("static gRPC endpoint must include http:// or https://".into());
    }
    let endpoint = Endpoint::from_shared(uri.to_string())
        .map_err(|e| format!("invalid static endpoint {uri}: {e}"))?;
    Ok(endpoint
        .connect_timeout(policy.connect_timeout)
        .http2_keep_alive_interval(policy.keepalive_interval)
        .keep_alive_timeout(policy.keepalive_timeout)
        .keep_alive_while_idle(true)
        .tcp_nodelay(true)
        .tcp_keepalive(Some(policy.tcp_keepalive)))
}

/// 与 tonic 默认连接器相同的 TCP 设置。它整体交给 tonic 的建连超时包住，所以上限也覆盖
/// 名字解析（tonic 默认连接器的 `connect_timeout` 只管 TCP 握手，不管 DNS）。
fn static_http_connector(policy: StaticChannelPolicy) -> HttpConnector {
    let mut http = HttpConnector::new();
    http.enforce_http(false);
    http.set_nodelay(true);
    http.set_keepalive(Some(policy.tcp_keepalive));
    http.set_connect_timeout(Some(policy.connect_timeout));
    http
}

/// 懒连接的静态通道，按 [`StaticChannelPolicy::DEFAULT`]：构造时不连下游。
pub fn connect_static_channel_lazy(uri: &str) -> Result<Channel, String> {
    connect_static_channel_lazy_with_policy(uri, StaticChannelPolicy::DEFAULT)
}

/// 同 [`connect_static_channel_lazy`]，按给定策略（例如网关配置的建连上限）。
pub fn connect_static_channel_lazy_with_policy(
    uri: &str,
    policy: StaticChannelPolicy,
) -> Result<Channel, String> {
    connect_static_channel_lazy_with(uri, policy, static_http_connector(policy))
}

/// 同 [`connect_static_channel_lazy`]，连接器与策略可换（测试用它模拟名字解析换地址）。
pub fn connect_static_channel_lazy_with<C>(
    uri: &str,
    policy: StaticChannelPolicy,
    connector: C,
) -> Result<Channel, String>
where
    C: Service<Uri, Response = TokioIo<TcpStream>> + Send + 'static,
    C::Future: Send,
    C::Error: std::error::Error + Send + Sync + 'static,
{
    Ok(static_grpc_endpoint(uri, policy)?.connect_with_connector_lazy(connector))
}

/// 立即建连的静态通道（策略同上），建连失败直接返回错误。
pub async fn connect_static_channel(uri: &str) -> Result<Channel, String> {
    let policy = StaticChannelPolicy::DEFAULT;
    static_grpc_endpoint(uri, policy)?
        .connect_with_connector(static_http_connector(policy))
        .await
        .map_err(|e| format!("connect {uri}: {e}"))
}

/// 调用失败是否出在传输层（连不上、连接被断、ping 超时），而不是对端回了一个 gRPC 状态。
///
/// tonic 把传输错误包成 `Status` 时会保留原始错误作为 source；对端回的状态没有 source。
pub fn is_transport_failure(status: &tonic::Status) -> bool {
    std::error::Error::source(status).is_some()
}

/// 进程级 gRPC 通道解析器：持有 `discovery://` 发现客户端、静态地址通道与路由丢弃时间三份缓存。
///
/// 每个服务进程在 bootstrap / wire 里建一个，以 `Arc` 传给所有需要按 authority 取通道的调用方。
pub struct GrpcChannelResolver {
    consul: ConsulAgent,
    /// `None`：静态注册（不发现），`discovery://` 解析失败。
    registry: Option<RegistryConfig>,
    discovery_clients: DashMap<String, Arc<Mutex<ServiceClient>>>,
    static_channels: DashMap<String, CachedStaticChannel>,
    /// When each route was last dropped by [`Self::forget_route_after_failure`].
    forgotten_at: DashMap<String, std::time::Instant>,
}

/// 自带一个独立的 Consul 句柄，只给测试和随后会被 `with_channels` 换掉的占位用；
/// 生产装配一律用 [`GrpcChannelResolver::new`] 注入进程共享的那个。
impl Default for GrpcChannelResolver {
    fn default() -> Self {
        Self {
            consul: ConsulAgent::new(),
            registry: None,
            discovery_clients: DashMap::new(),
            static_channels: DashMap::new(),
            forgotten_at: DashMap::new(),
        }
    }
}

impl GrpcChannelResolver {
    /// `registry` 是本进程的 `registry` 段：静态模式下 `discovery://` 不可用。
    pub fn new(consul: ConsulAgent, registry: &(impl RegistryView + ?Sized)) -> Self {
        Self {
            consul,
            registry: registry.registry_config(),
            discovery_clients: DashMap::new(),
            static_channels: DashMap::new(),
            forgotten_at: DashMap::new(),
        }
    }

    /// 按本进程的 `registry` 段为 `service_name` 建一个发现器；静态注册时为 `None`。
    pub async fn create_discover(
        &self,
        service_name: &str,
    ) -> Result<Option<super::ServiceDiscover>, Box<dyn std::error::Error + Send + Sync>> {
        match &self.registry {
            Some(registry) => {
                create_discover_from_registry_config(&self.consul, registry, service_name)
                    .await
                    .map(Some)
            }
            None => Ok(None),
        }
    }

    /// 本进程的 Consul 句柄，供同一进程里的注册与发现共用。
    pub fn consul(&self) -> &ConsulAgent {
        &self.consul
    }

    /// 按 endpoint / authority 解析 gRPC 通道（静态或 `discovery://`）。
    pub async fn resolve(&self, grpc_authority: &str) -> Result<Channel, String> {
        if is_discovery_route_authority(grpc_authority) {
            let service_name = service_name_from_discovery_route(grpc_authority)
                .ok_or_else(|| format!("invalid discovery route: {grpc_authority}"))?;
            return self.resolve_discovery_channel(service_name).await;
        }
        self.resolve_static_channel(grpc_authority)
    }

    /// 同 [`Self::resolve`]，但静态地址按给定 [`StaticChannelPolicy`] 新建懒连接通道，不进
    /// 缓存：供启动时一次建好、自己持有通道的调用方（网关的下游客户端）按配置的建连上限连接。
    /// `discovery://` 路由照常走服务发现，建连由发现客户端决定，不受该策略影响。
    pub async fn resolve_with_policy(
        &self,
        grpc_authority: &str,
        policy: StaticChannelPolicy,
    ) -> Result<Channel, String> {
        if is_discovery_route_authority(grpc_authority) {
            return self.resolve(grpc_authority).await;
        }
        connect_static_channel_lazy_with(grpc_authority, policy, static_http_connector(policy))
    }

    /// 按逻辑服务名发现通道（等价于 `resolve(discovery://name)`）。
    pub async fn resolve_discovered_service(&self, service_name: &str) -> Result<Channel, String> {
        self.resolve_discovery_channel(service_name).await
    }

    /// 带超时的 `ServiceClient::get_channel`（避免对未注册下游无限等待）；失败时丢弃该服务缓存的
    /// 发现客户端。
    pub async fn discovered_channel_with_timeout(
        &self,
        service_name: &str,
        client: &mut ServiceClient,
    ) -> Result<Channel, String> {
        match tokio::time::timeout(DISCOVERY_CHANNEL_TIMEOUT, client.get_channel()).await {
            Ok(Ok(channel)) => Ok(channel),
            Ok(Err(e)) => {
                self.discovery_clients.remove(service_name);
                Err(format!("discover {service_name}: {e}"))
            }
            Err(_) => {
                self.discovery_clients.remove(service_name);
                Err(format!(
                    "discover {service_name}: timeout after {}s (not registered or unreachable)",
                    DISCOVERY_CHANNEL_TIMEOUT.as_secs()
                ))
            }
        }
    }

    /// 有注册中心则发现，否则连接静态 URI（本地开发回退）。
    pub async fn connect_with_fallback(
        &self,
        service_name: &str,
        static_fallback_uri: &str,
    ) -> Result<Channel, String> {
        if self.registry.is_some() {
            match self.resolve_discovery_channel(service_name).await {
                Ok(channel) => return Ok(channel),
                Err(e) => {
                    tracing::warn!(
                        service_name,
                        error = %e,
                        fallback = static_fallback_uri,
                        "discovery failed, using static fallback"
                    );
                }
            }
        }
        tokio::time::timeout(
            DISCOVERY_CHANNEL_TIMEOUT,
            connect_static_channel(static_fallback_uri),
        )
        .await
        .map_err(|_| {
            format!(
                "timeout connecting to static fallback {} ({}s)",
                static_fallback_uri,
                DISCOVERY_CHANNEL_TIMEOUT.as_secs()
            )
        })?
        .map_err(|e| format!("static fallback {static_fallback_uri}: {e}"))
    }

    /// 某个静态地址当前是否有缓存的通道（供观测与测试：确认调用方走的是本解析器的静态通道，以及
    /// 传输层失败后缓存已被丢弃）。
    pub fn is_static_channel_cached(&self, grpc_authority: &str) -> bool {
        self.static_channels.contains_key(grpc_authority)
    }

    /// 丢弃某个静态地址的缓存通道：下一次 [`Self::resolve`] 新建通道，重新解析名字、
    /// 新建连接，不再沿用旧通道的重连状态。`discovery://` 路由不受影响。
    pub fn invalidate_static_channel(&self, grpc_authority: &str) {
        self.static_channels.remove(grpc_authority);
    }

    /// 调用 `grpc_authority` 失败后调用：失败出在传输层时丢弃该静态通道（见
    /// [`Self::invalidate_static_channel`]）；对端回的业务状态不动缓存。返回是否丢弃了。
    pub fn invalidate_static_channel_on_transport_failure(
        &self,
        grpc_authority: &str,
        status: &tonic::Status,
    ) -> bool {
        if is_discovery_route_authority(grpc_authority) || !is_transport_failure(status) {
            return false;
        }
        self.invalidate_static_channel(grpc_authority);
        true
    }

    /// 经 `grpc_authority` 的调用没有以对端的回答结束（传输层失败，或调用方自己的超时在它报错前就
    /// 取消了它）后调用：丢弃该路由缓存的静态通道或 `discovery://` 发现客户端，下一次
    /// [`Self::resolve`] 重新解析、新建连接。
    ///
    /// 对端重启后，发现客户端里连接失败的实例被剔除、同一实例键又不会重新插入，取通道就一直等可用实例；
    /// 调用方（例如 PreSend Hook，1 s）的超时比 [`DISCOVERY_CHANNEL_TIMEOUT`] 短，那里的清理永远轮不到，
    /// 之后每次调用都超时。同一路由每 [`ROUTE_FORGET_INTERVAL`] 至多丢弃一次。返回是否丢弃了。
    pub fn forget_route_after_failure(&self, grpc_authority: &str) -> bool {
        let now = std::time::Instant::now();
        let mut due = true;
        self.forgotten_at
            .entry(grpc_authority.to_owned())
            .and_modify(|at| {
                if now.duration_since(*at) < ROUTE_FORGET_INTERVAL {
                    due = false;
                } else {
                    *at = now;
                }
            })
            .or_insert(now);
        if due {
            match service_name_from_discovery_route(grpc_authority) {
                Some(service) => self.invalidate_discovered_service(service),
                None => self.invalidate_static_channel(grpc_authority),
            }
        }
        due
    }

    /// 清除指定逻辑服务的发现客户端缓存（Pod 漂移 / 滚动发布后下次 RPC 重新选实例）。
    pub fn invalidate_discovered_service(&self, service_name: &str) {
        self.discovery_clients.remove(service_name);
    }

    fn resolve_static_channel(&self, grpc_authority: &str) -> Result<Channel, String> {
        if let Some(cached) = self.static_channels.get(grpc_authority)
            && cached.usable()
        {
            return Ok(cached.channel.clone());
        }
        let channel = connect_static_channel_lazy(grpc_authority)?;
        self.static_channels.insert(
            grpc_authority.to_string(),
            CachedStaticChannel::new(channel.clone()),
        );
        Ok(channel)
    }

    async fn resolve_discovery_channel(&self, service_name: &str) -> Result<Channel, String> {
        // 先克隆出 Arc 再加锁：不能持着 DashMap 分片的读守卫去等异步锁。
        let cached = self
            .discovery_clients
            .get(service_name)
            .map(|client| Arc::clone(&client));
        if let Some(client) = cached {
            let mut guard = client.lock().await;
            return self
                .discovered_channel_with_timeout(service_name, &mut guard)
                .await;
        }

        let registry = self
            .registry
            .as_ref()
            .ok_or_else(|| format!("service discovery not configured for {service_name}"))?;
        let discover = create_discover_from_registry_config(&self.consul, registry, service_name)
            .await
            .map_err(|e| format!("create discover for {service_name}: {e}"))?;
        let client = Arc::new(Mutex::new(ServiceClient::new(discover)));
        self.discovery_clients
            .insert(service_name.to_string(), Arc::clone(&client));
        let mut guard = client.lock().await;
        self.discovered_channel_with_timeout(service_name, &mut guard)
            .await
    }
}

#[cfg(test)]
mod static_route_tests {
    use super::*;

    /// 按策略解析的静态通道由调用方自己持有，不进共享缓存。静态地址必须显式声明协议。
    #[tokio::test]
    async fn policy_channels_are_built_fresh_and_not_cached() {
        let policy = StaticChannelPolicy {
            connect_timeout: Duration::from_secs(7),
            ..StaticChannelPolicy::DEFAULT
        };
        let resolver = GrpcChannelResolver::default();
        for authority in ["http://127.0.0.1:59871", "http://127.0.0.1:59872"] {
            resolver
                .resolve_with_policy(authority, policy)
                .await
                .expect("lazy static channel");
            assert!(!resolver.is_static_channel_cached(authority), "{authority}");
        }
        for authority in ["127.0.0.1:59872", "http://bad host"] {
            assert!(
                resolver
                    .resolve_with_policy(authority, policy)
                    .await
                    .is_err()
            );
        }
    }

    struct Echo;

    #[tonic::async_trait]
    impl flare_im_core_protocol_grpc::capability::hook_plugin_service_server::HookPluginService
        for Echo
    {
        async fn call(
            &self,
            request: tonic::Request<flare_im_core_protocol_grpc::capability::GenericRequest>,
        ) -> Result<
            tonic::Response<flare_im_core_protocol_grpc::capability::GenericResponse>,
            tonic::Status,
        > {
            Ok(tonic::Response::new(
                flare_im_core_protocol_grpc::capability::GenericResponse {
                    ok: true,
                    request_id: request.into_inner().request_id,
                    ..Default::default()
                },
            ))
        }
    }

    fn runtime() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    }

    /// 缓存的静态通道由建它的运行时上的任务驱动。之后另一个运行时上的调用方（同一进程里的另一个测试，
    /// 它的服务恰好拿到同一个临时端口）拿到自己的新通道，而不是 worker 已随前一个运行时结束的那条：
    /// 经那条通道的调用都在发出前失败（`Service was not ready`，不带传输层 source，从来不被丢弃）。
    #[test]
    fn a_channel_cached_on_a_finished_runtime_is_rebuilt() {
        use flare_im_core_protocol_grpc::capability::GenericRequest;
        use flare_im_core_protocol_grpc::capability::hook_plugin_service_client::HookPluginServiceClient;
        use flare_im_core_protocol_grpc::capability::hook_plugin_service_server::HookPluginServiceServer;

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let authority = format!("http://{}", listener.local_addr().unwrap());
        let resolver = GrpcChannelResolver::default();
        runtime().block_on(async {
            resolver
                .resolve(&authority)
                .await
                .expect("lazy static channel");
        });
        assert!(resolver.is_static_channel_cached(&authority));

        runtime().block_on(async {
            listener.set_nonblocking(true).unwrap();
            let listener = tokio::net::TcpListener::from_std(listener).unwrap();
            tokio::spawn(
                tonic::transport::Server::builder()
                    .add_service(HookPluginServiceServer::new(Echo))
                    .serve_with_incoming(tonic::transport::server::TcpIncoming::from(listener)),
            );
            let channel = resolver.resolve(&authority).await.unwrap();
            let answer = tokio::time::timeout(
                Duration::from_secs(10),
                HookPluginServiceClient::new(channel).call(GenericRequest {
                    request_id: "r1".into(),
                    ..Default::default()
                }),
            )
            .await
            .expect("the call returns")
            .expect("the server answers through the address's channel");
            assert_eq!(answer.into_inner().request_id, "r1");
        });
    }

    /// A peer that stopped answering (here: it accepts and never speaks HTTP/2) leaves its cached
    /// channel hanging. After the caller's timeout cancels a call and forgets the route, the next
    /// resolve builds a new channel that reaches the restarted peer on the same address, and a
    /// second failure within the interval does not rebuild again.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_dead_channel_is_replaced_after_a_cancelled_call() {
        use flare_im_core_protocol_grpc::capability::GenericRequest;
        use flare_im_core_protocol_grpc::capability::hook_plugin_service_client::HookPluginServiceClient;
        use flare_im_core_protocol_grpc::capability::hook_plugin_service_server::HookPluginServiceServer;

        let dead = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = dead.local_addr().unwrap();
        let authority = format!("http://{address}");
        let held = Arc::new(std::sync::Mutex::new(Vec::new()));
        let holding = Arc::clone(&held);
        let acceptor = tokio::spawn(async move {
            while let Ok((socket, _)) = dead.accept().await {
                holding.lock().unwrap().push(socket);
            }
        });
        let call = |channel: Channel| async move {
            tokio::time::timeout(
                Duration::from_millis(500),
                HookPluginServiceClient::new(channel).call(GenericRequest {
                    request_id: "r1".into(),
                    ..Default::default()
                }),
            )
            .await
        };
        let resolver = GrpcChannelResolver::default();
        let stale = resolver.resolve(&authority).await.unwrap();
        assert!(
            !matches!(call(stale).await, Ok(Ok(_))),
            "the dead peer never answers"
        );
        assert!(resolver.forget_route_after_failure(&authority));
        assert!(!resolver.is_static_channel_cached(&authority));
        assert!(!resolver.forget_route_after_failure(&authority), "bounded");

        // The peer restarts on the same address; the old connection stays open and silent.
        acceptor.abort();
        let _ = acceptor.await;
        let restarted = tokio::net::TcpListener::bind(address).await.unwrap();
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(HookPluginServiceServer::new(Echo))
                .serve_with_incoming(tonic::transport::server::TcpIncoming::from(restarted)),
        );
        let answer = call(resolver.resolve(&authority).await.unwrap())
            .await
            .expect("the new channel answers in time")
            .expect("the restarted peer answers");
        assert_eq!(answer.into_inner().request_id, "r1");
        assert!(
            !held.lock().unwrap().is_empty(),
            "the dead connection is still open"
        );
    }

    #[test]
    fn access_gateway_fallback_is_its_grpc_listener_not_public_edge() {
        assert_eq!(
            default_static_grpc_fallback(ACCESS_GATEWAY),
            STATIC_ACCESS_GATEWAY_GRPC_URI
        );
        assert_eq!(STATIC_ACCESS_GATEWAY_GRPC_URI, "http://127.0.0.1:60060");
    }
}
