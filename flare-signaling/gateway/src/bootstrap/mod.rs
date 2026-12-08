//! 服务模块 - 包含服务启动、注册和管理相关功能

pub mod config;
mod wire;

pub use wire::{ApplicationContext, GrpcServices};

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;

use crate::bootstrap::config::{PortConfig, SignalingGatewayConfig};
use flare_im_core_contracts::service_names::ACCESS_GATEWAY;
use flare_im_core_service_kit::config::Startup;
use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, Result};
use flare_im_server_runtime::config::Registry;
use tracing::{error, info};

/// 进程入口：加载配置、初始化日志后构建上下文并启动服务。
pub async fn run() -> Result<()> {
    let Startup {
        config,
        tracing: _tracing,
        ..
    } = flare_im_core_service_kit::config::start(SignalingGatewayConfig::load);
    let config = Arc::new(config);
    let ports = &config.ports;
    info!(
        "端口配置: gRPC {}:{}, WebSocket {}:{}, QUIC {}:{}",
        config.host, ports.grpc_port, config.host, ports.ws_port, config.host, ports.quic_port
    );

    let consul = flare_im_core_service_kit::discovery::ConsulAgent::new();
    let (tokens, watch) = config
        .service
        .application_tokens
        .subscribe(&config.registry, &consul, ACCESS_GATEWAY)
        .await?;
    tokens
        .register_age_metric(&flare_im_core_service_kit::metrics::REGISTRY)
        .map_err(|error| flare_im_server_runtime::error::FlareError::system(error.to_string()))?;
    let context = match wire::initialize(config.clone(), &consul, Arc::new(tokens)).await {
        Ok(ctx) => {
            info!("应用上下文创建成功");
            ctx
        }
        Err(e) => {
            error!(error = %e, "应用上下文创建失败");
            return Err(e);
        }
    };
    start_services(context, consul, &config, watch).await
}

/// 启动服务
pub async fn start_services(
    context: ApplicationContext,
    consul: flare_im_core_service_kit::discovery::ConsulAgent,
    config: &SignalingGatewayConfig,
    watch: impl Future<Output = ()> + Send + 'static,
) -> Result<()> {
    use flare_im_server_runtime::lifecycle::RuntimeConfig;

    let (gateway_id, region) = (context.gateway_id.clone(), context.region.clone());
    let registry: Registry = config.registry.clone();
    StartupBanner::new(
        gateway_id.clone(),
        region.clone(),
        config.ports.clone(),
        config.host.to_string(),
    )
    .print();

    let metrics_config = context.metrics_config.clone();
    let usage = context.usage;
    let zone = context.zone.clone();
    let lease = context.lease.clone();
    let build_reporter = context.build_reporter.clone();

    // 就绪探针挂在指标端口（`/readyz`）：注册完成才就绪；停机一开始转 503，指标端口一直开到
    // 长连接服务器关完连接（`drained`），负载均衡在排空期间探测到的是 503 而不是连接被拒。
    let readiness = Arc::new(flare_im_core_service_kit::health::Readiness::default());
    let (drained_tx, drained_rx) = tokio::sync::watch::channel(false);
    let long_conn_readiness = readiness.clone();

    let grpc_addr = config.grpc_addr();

    ensure_long_connection_server(&context.long_connection_server).await?;

    let config = RuntimeConfig::default().with_shutdown_timeout(std::time::Duration::from_secs(10));

    let grpc_metrics = flare_im_core_service_kit::metrics::GrpcMetricsLayer::new(ACCESS_GATEWAY);
    let runtime = flare_im_core_service_kit::ImServiceRuntimePlan {
        service_name: ACCESS_GATEWAY.to_string(),
        address: grpc_addr,
        // 指标端口由下面带 `/readyz` 的出口接管，这里不再单独起一个。
        metrics: flare_im_core_service_kit::metrics::MetricsEndpointConfig::disabled(),
        health_targets: Vec::new(),
    }
    .service_runtime()
    .with_config(config)
    .add_spawn_with_shutdown("grpc-server", move |shutdown_rx| {
        serve_grpc(
            context.grpc_services.access_gateway_handler.clone(),
            grpc_addr,
            grpc_metrics,
            shutdown_rx,
        )
    })
    .add_spawn_with_shutdown("usage-flush", move |shutdown_rx| usage.run(shutdown_rx))
    .add_spawn_with_shutdown("application-token-material", move |shutdown| async move {
        tokio::select! {
            _ = shutdown => Ok(()),
            _ = watch => Err(std::io::Error::other("application token Watch exited").into()),
        }
    })
    .add_spawn_with_shutdown("long-conn-server", move |shutdown_rx| {
        drain_long_connection_server(
            context.long_connection_server.clone(),
            long_conn_readiness,
            drained_tx,
            shutdown_rx,
        )
    });
    let runtime = flare_im_core_service_kit::metrics::attach_metrics_endpoint_with_readiness(
        runtime,
        ACCESS_GATEWAY,
        metrics_config,
        readiness.clone(),
        wait_drained(drained_rx.clone(), DRAIN_WAIT),
    );
    let runtime = attach_gateway_reporting(runtime, lease, build_reporter, drained_rx);

    // 运行服务（带服务注册）
    let gateway_id_for_reg = gateway_id.clone();
    let instance_metadata = registration_metadata(region.as_deref(), zone.as_deref());

    runtime
        .run_with_registration(move |addr| {
            let gateway_id_clone = gateway_id_for_reg.clone();
            let metadata = instance_metadata.clone();
            let consul = consul.clone();
            let registry_config = registry.clone();

            Box::pin(async move {
                let registry = flare_im_core_service_kit::discovery::adapt_registry(
                    flare_im_core_service_kit::discovery::register_service_from_config_with_metadata(
                        &consul,
                        &registry_config,
                        ACCESS_GATEWAY,
                        addr,
                        Some(gateway_id_clone.clone()),
                        (!metadata.is_empty()).then(|| metadata.clone()),
                    )
                    .await?,
                );

                if registry.is_some() {
                    info!(
                        "Service registered: {} (instance_id={}, metadata={:?})",
                        ACCESS_GATEWAY, gateway_id_clone, metadata
                    );
                }
                // 所有任务已就绪、注册已完成：开始对外报就绪
                readiness.mark_ready();

                Ok(registry)
            })
        })
        .await?;

    Ok(())
}

type TaskResult = std::result::Result<(), Box<dyn std::error::Error + Send + Sync>>;

/// 验证长连接服务器已启动
async fn ensure_long_connection_server(
    server: &tokio::sync::Mutex<Option<flare_im_transport::server::builder::flare::FlareServer>>,
) -> Result<()> {
    let server_guard = server.lock().await;
    if server_guard.is_none() {
        error!("长连接服务器未启动");
        return Err(
            ErrorBuilder::new(ErrorCode::InternalError, "长连接服务器未启动").build_error(),
        );
    }
    info!("长连接服务器已在 wire.rs 中启动");
    Ok(())
}

/// gRPC 服务任务
async fn serve_grpc(
    handler: Arc<crate::interface::grpc::handler::AccessGatewayHandler>,
    addr: SocketAddr,
    grpc_metrics: flare_im_core_service_kit::metrics::GrpcMetricsLayer,
    shutdown_rx: tokio::sync::oneshot::Receiver<()>,
) -> TaskResult {
    use flare_im_core_protocol_grpc::access_gateway::access_gateway_service_server::AccessGatewayServiceServer;
    use flare_im_server_runtime::middleware::ContextLayer;
    use tonic::transport::Server;

    info!("Starting gRPC server on {}", addr);

    let service = ContextLayer::new()
        .allow_missing()
        .layer(AccessGatewayServiceServer::new((*handler).clone()));

    let result = Server::builder()
        .layer(grpc_metrics)
        .add_service(service)
        .serve_with_shutdown(addr, async {
            let _ = shutdown_rx.await;
            info!("gRPC server shutdown signal received");
        })
        .await;

    match result {
        Ok(_) => {
            info!("gRPC server stopped gracefully");
            Ok(())
        }
        Err(e) => {
            error!(error = %e, "gRPC server failed");
            Err(format!("gRPC server error: {}", e).into())
        }
    }
}

/// 长连接服务器任务
async fn drain_long_connection_server(
    server: Arc<
        tokio::sync::Mutex<Option<flare_im_transport::server::builder::flare::FlareServer>>,
    >,
    readiness: Arc<flare_im_core_service_kit::health::Readiness>,
    drained_tx: tokio::sync::watch::Sender<bool>,
    shutdown_rx: tokio::sync::oneshot::Receiver<()>,
) -> TaskResult {
    info!("Long connection server is running");

    // 等待 shutdown 信号
    let _ = shutdown_rx.await;
    info!("Long connection server shutdown signal received");
    readiness.mark_draining();

    // 停止服务器：按现有断开逻辑关闭全部连接（各连接向 Online 注销）
    if let Some(s) = server.lock().await.take() {
        info!("Stopping long connection server...");
        if let Err(e) = s.stop().await {
            error!(error = %e, "Failed to stop long connection server");
        } else {
            info!("Long connection server stopped gracefully");
        }
    }
    // 连接关完再放行租约删除与 `/readyz` 下线
    let _ = drained_tx.send(true);

    Ok(())
}

/// 挂上租约续期与构建分布上报两条后台循环（各自没配时跳过）。
fn attach_gateway_reporting(
    runtime: flare_im_server_runtime::lifecycle::ServiceRuntime,
    lease: Option<Arc<crate::infrastructure::adapters::gateway_lease_redis::GatewayLeaseWriter>>,
    build_reporter: Option<
        Arc<crate::infrastructure::adapters::connection_build_reporter_redis::ConnectionBuildReporter>,
    >,
    drained_rx: tokio::sync::watch::Receiver<bool>,
) -> flare_im_server_runtime::lifecycle::ServiceRuntime {
    // 网关租约续期；停机时等连接关完再删租约
    let runtime = match lease {
        Some(lease) => {
            let drained = wait_drained(drained_rx, DRAIN_WAIT);
            runtime.add_spawn_with_shutdown("gateway-lease", move |shutdown_rx| {
                lease.run(shutdown_rx, drained)
            })
        }
        None => runtime,
    };

    // 构建分布上报；停机时删掉本网关写的数据
    match build_reporter {
        Some(reporter) => runtime
            .add_spawn_with_shutdown("gateway-connection-builds", move |shutdown_rx| {
                reporter.run(shutdown_rx)
            }),
        None => runtime,
    }
}

/// 停机时等长连接服务器关完连接的上限：留在运行时 10s 停机时限之内，租约删除与指标端口收尾都还来得及。
const DRAIN_WAIT: std::time::Duration = std::time::Duration::from_secs(8);

/// 等到长连接服务器关完连接（或超过 `limit`）。
async fn wait_drained(mut drained: tokio::sync::watch::Receiver<bool>, limit: std::time::Duration) {
    let _ = tokio::time::timeout(limit, drained.wait_for(|done| *done)).await;
}

/// 写进服务发现实例元数据的 region / zone（未配置的不写）。
fn registration_metadata(region: Option<&str>, zone: Option<&str>) -> HashMap<String, String> {
    [("region", region), ("zone", zone)]
        .into_iter()
        .filter_map(|(key, value)| {
            value
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(|value| (key.to_string(), value.to_string()))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registration_metadata_carries_configured_region_and_zone() {
        let metadata = registration_metadata(Some("cn-north"), Some("az-1"));
        assert_eq!(metadata.get("region").map(String::as_str), Some("cn-north"));
        assert_eq!(metadata.get("zone").map(String::as_str), Some("az-1"));
        assert!(registration_metadata(None, Some(" ")).is_empty());
    }

    #[tokio::test]
    async fn drain_wait_returns_when_connections_are_closed_or_the_limit_passes() {
        let (tx, rx) = tokio::sync::watch::channel(false);
        let waiting = tokio::spawn(wait_drained(rx.clone(), std::time::Duration::from_secs(5)));
        tx.send(true).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(1), waiting)
            .await
            .expect("drained signal releases the wait")
            .unwrap();

        let (_tx, rx) = tokio::sync::watch::channel(false);
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            wait_drained(rx, std::time::Duration::from_millis(20)),
        )
        .await
        .expect("the limit bounds the wait");
    }
}

// 服务启动信息展示模块

/// 启动信息展示器
pub struct StartupBanner {
    /// 网关 ID
    pub gateway_id: String,
    /// 地区
    pub region: Option<String>,
    /// 端口配置
    pub port_config: PortConfig,
    /// 服务器地址
    pub address: String,
    /// gRPC 服务列表
    pub grpc_services: Vec<GrpcServiceEntry>,
}

/// gRPC 服务信息
#[derive(Debug, Clone)]
pub struct GrpcServiceEntry {
    /// 服务名称
    pub name: String,
    /// 服务描述
    pub description: String,
}

impl StartupBanner {
    /// 创建启动信息
    pub fn new(
        gateway_id: String,
        region: Option<String>,
        port_config: PortConfig,
        address: String,
    ) -> Self {
        Self {
            gateway_id,
            region,
            port_config,
            address,
            grpc_services: vec![GrpcServiceEntry {
                name: "AccessGateway".to_string(),
                description: "业务系统推送消息".to_string(),
            }],
        }
    }

    /// 打印启动信息
    pub fn print(&self) {
        use tracing::info;

        info!("");
        info!("╔════════════════════════════════════════════════════════════════╗");
        info!("║          Flare Access Gateway 服务启动成功                    ║");
        info!("╚════════════════════════════════════════════════════════════════╝");
        info!("");

        // 网关信息
        info!("网关信息:");
        info!("   Gateway ID: {}", self.gateway_id);
        if let Some(ref region) = self.region {
            info!("   Region:     {}", region);
        }
        info!("");

        // gRPC 服务信息
        info!("gRPC 服务 (服务间调用，已注册到服务注册中心):");
        let grpc_addr = format!("{}:{}", self.address, self.port_config.grpc_port);
        info!("   gRPC 地址:  {}", grpc_addr);
        info!("");
        info!("   服务列表:");
        for service in &self.grpc_services {
            info!("     • {} - {}", service.name, service.description);
        }
        info!("");

        // 长连接服务信息
        info!("长连接服务 (客户端连接):");
        let ws_addr = format!("{}:{}", self.address, self.port_config.ws_port);
        let quic_addr = format!("{}:{}", self.address, self.port_config.quic_port);
        info!(
            "   WebSocket:  {} (ws://{} 或 wss://{})",
            ws_addr, ws_addr, ws_addr
        );
        info!("   QUIC:       {} (quic://{})", quic_addr, quic_addr);
        info!("");

        // 端口映射说明
        info!("端口说明:");
        info!(
            "   • gRPC 端口 ({}) 用于服务间调用，已注册到服务注册中心",
            self.port_config.grpc_port
        );
        info!(
            "   • WebSocket 端口 ({}) 用于客户端 WebSocket 连接",
            self.port_config.ws_port
        );
        info!(
            "   • QUIC 端口 ({}) 用于客户端 QUIC 连接",
            self.port_config.quic_port
        );
        info!("");

        // 连接示例
        info!("连接示例:");
        info!("   客户端连接 WebSocket:");
        info!("     ws://{}/ws", ws_addr);
        info!("   客户端连接 QUIC:");
        info!("     quic://{}", quic_addr);
        info!("   业务系统调用 gRPC:");
        info!("     grpc://{}", grpc_addr);
        info!("");

        info!("所有服务已就绪，等待客户端连接...");
        info!("");
    }

    /// 获取 gRPC 地址
    pub fn grpc_addr(&self) -> Result<SocketAddr> {
        format!("{}:{}", self.address, self.port_config.grpc_port)
            .parse()
            .map_err(|err| {
                ErrorBuilder::new(
                    ErrorCode::InvalidParameter,
                    format!("Invalid gRPC address: {}", err),
                )
                .build_error()
            })
    }

    /// 获取 WebSocket 地址
    pub fn ws_addr(&self) -> String {
        format!("{}:{}", self.address, self.port_config.ws_port)
    }

    /// 获取 QUIC 地址
    pub fn quic_addr(&self) -> String {
        format!("{}:{}", self.address, self.port_config.quic_port)
    }
}
