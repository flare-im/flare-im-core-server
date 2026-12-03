//! 按 `registry` 段（[`RegistryView`]）的统一 gRPC 连接与 [`GatewayRouter`] 构建。
//!
//! ## 启动 vs 运行时
//! - [`connect_grpc_channel_lazy`]：**进程启动**用，不等待注册中心，避免微服务启动顺序耦合。
//! - [`connect_grpc_channel`]：**首包 RPC / 运行时**用，限时发现，失败回退静态 lazy。
//!
//! 禁止在 `wire::initialize` / `main` 中调用会阻塞等待对端实例上线的连接 API。

use std::sync::Arc;

use tonic::transport::Channel;

use crate::ServiceClient;
use crate::discovery::ConsulAgent;
use crate::discovery::RegistryView;
use crate::gateway::{GatewayRouter, GatewayRouterConfig};

use super::channel_resolve::{
    DISCOVERY_CHANNEL_TIMEOUT, STATIC_ACCESS_GATEWAY_GRPC_URI, StaticChannelPolicy,
    connect_static_channel_lazy_with_policy,
};
use super::init::create_discover_from_config;

/// 静态地址的懒连接通道，建连上限与 HTTP/2 探活见 [`StaticChannelPolicy`]。
fn connect_static_lazy(
    static_fallback_uri: &str,
    policy: StaticChannelPolicy,
) -> Result<Channel, Box<dyn std::error::Error + Send + Sync>> {
    Ok(connect_static_channel_lazy_with_policy(
        static_fallback_uri,
        policy,
    )?)
}

/// 启动期连接：立即返回 lazy Channel，**不**等待 Consul / 对端进程。
/// 静态注册走地址簿 `registry.static.core`，否则连 `static_fallback_uri`。
pub fn connect_grpc_channel_lazy(
    registry: &impl RegistryView,
    dependency: &str,
    _service_type: &str,
    static_fallback_uri: &str,
) -> Result<Channel, Box<dyn std::error::Error + Send + Sync>> {
    if registry.static_mode() {
        let endpoint = registry.static_endpoint(dependency)?;
        return connect_static_lazy(&endpoint, StaticChannelPolicy::DEFAULT);
    }
    connect_static_lazy(static_fallback_uri, StaticChannelPolicy::DEFAULT)
}

/// 运行时连接：限时服务发现，失败则回退静态 lazy（用于首包 RPC 或需立即可用通道的场景）。
pub async fn connect_grpc_channel(
    consul: &ConsulAgent,
    registry: &impl RegistryView,
    dependency: &str,
    service_type: &str,
    static_fallback_uri: &str,
) -> Result<Channel, Box<dyn std::error::Error + Send + Sync>> {
    connect_grpc_channel_with_policy(
        consul,
        registry,
        dependency,
        service_type,
        static_fallback_uri,
        StaticChannelPolicy::DEFAULT,
    )
    .await
}

/// 同 [`connect_grpc_channel`]，静态回退按给定策略建连；注册中心发现到的通道不受该策略影响。
pub async fn connect_grpc_channel_with_policy(
    consul: &ConsulAgent,
    app_config: &impl RegistryView,
    dependency: &str,
    service_type: &str,
    static_fallback_uri: &str,
    policy: StaticChannelPolicy,
) -> Result<Channel, Box<dyn std::error::Error + Send + Sync>> {
    if app_config.static_mode() {
        let endpoint = app_config.static_endpoint(dependency)?;
        return connect_static_lazy(&endpoint, policy);
    }
    match create_discover_from_config(consul, app_config, service_type).await? {
        Some(discover) => {
            let mut client = ServiceClient::new(discover);
            match tokio::time::timeout(DISCOVERY_CHANNEL_TIMEOUT, client.get_channel()).await {
                Ok(Ok(channel)) => Ok(channel),
                Ok(Err(e)) => {
                    tracing::warn!(
                        service_type,
                        error = %e,
                        fallback = static_fallback_uri,
                        "service discovery failed, using static fallback"
                    );
                    connect_static_lazy(static_fallback_uri, policy)
                }
                Err(_) => {
                    tracing::warn!(
                        service_type,
                        timeout_secs = DISCOVERY_CHANNEL_TIMEOUT.as_secs(),
                        fallback = static_fallback_uri,
                        "service discovery timed out, using static fallback"
                    );
                    connect_static_lazy(static_fallback_uri, policy)
                }
            }
        }
        None => connect_static_lazy(static_fallback_uri, policy),
    }
}

/// 构建 [`GatewayRouter`]：有注册中心时注入双份 `ServiceDiscover` + [`ServiceClient`]；无则静态回退。
/// `session_redis_url` 是 Online 会话 Redis（网关租约同在此库）；`None` 时不查租约。
pub async fn build_gateway_router(
    consul: &ConsulAgent,
    registry: &impl RegistryView,
    access_gateway_service_name: &str,
    static_fallback: Option<String>,
    session_redis_url: Option<&str>,
) -> Result<Arc<GatewayRouter>, Box<dyn std::error::Error + Send + Sync>> {
    let router = build_gateway_router_without_lease(
        consul,
        registry,
        access_gateway_service_name,
        static_fallback,
    )
    .await?;
    let Some(url) = session_redis_url else {
        tracing::info!("Online session redis not configured; gateway lease checks disabled");
        return Ok(router);
    };
    match crate::gateway::lease::GatewayLeaseProbe::from_redis_url(url) {
        Ok(probe) => router.attach_lease_probe(Arc::new(probe)),
        Err(error) => tracing::warn!(
            %error,
            "invalid Online session redis url; gateway lease checks disabled"
        ),
    }
    Ok(router)
}

async fn build_gateway_router_without_lease(
    consul: &ConsulAgent,
    app_config: &impl RegistryView,
    access_gateway_service_name: &str,
    static_fallback: Option<String>,
) -> Result<Arc<GatewayRouter>, Box<dyn std::error::Error + Send + Sync>> {
    match create_discover_from_config(consul, app_config, access_gateway_service_name).await? {
        Some(discover_lb) => {
            let discover_filter =
                create_discover_from_config(consul, app_config, access_gateway_service_name)
                    .await?
                    .ok_or_else(|| -> Box<dyn std::error::Error + Send + Sync> {
                        "access gateway second discover missing (registry misconfigured)".into()
                    })?;
            let service_client = ServiceClient::new(discover_lb);
            Ok(GatewayRouter::with_service_client_and_discover(
                GatewayRouterConfig {
                    access_gateway_service: access_gateway_service_name.to_string(),
                    static_fallback_endpoint: static_fallback,
                    ..Default::default()
                },
                service_client,
                discover_filter,
            ))
        }
        None => {
            let ep = static_fallback.unwrap_or_else(|| STATIC_ACCESS_GATEWAY_GRPC_URI.to_string());
            tracing::info!(
                endpoint = %ep,
                "No registry configured; GatewayRouter using static Access Gateway endpoint"
            );
            Ok(GatewayRouter::new(GatewayRouterConfig {
                access_gateway_service: access_gateway_service_name.to_string(),
                static_fallback_endpoint: Some(ep),
                ..Default::default()
            }))
        }
    }
}

#[cfg(test)]
#[path = "grpc_connect_tests.rs"]
pub(crate) mod tests;
