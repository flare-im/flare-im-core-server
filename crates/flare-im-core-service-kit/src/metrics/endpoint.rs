//! 指标端点：路径配置、各注册表的 Prometheus 文本编码、HTTP 服务与就绪探针。

use super::*;
use axum::serve::Listener;
use flare_im_server_runtime::error::{ErrorCode, FlareError, Result};
use flare_im_server_runtime::gateway::metrics::{ExporterConfig, PrivateMetricsListener};

/// Prometheus 指标 HTTP 出口配置。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MetricsEndpointConfig {
    pub enabled: bool,
    pub address: String,
    pub port: u16,
    pub path: String,
}

impl MetricsEndpointConfig {
    pub fn new(address: impl Into<String>, port: u16) -> Self {
        Self {
            enabled: true,
            address: address.into(),
            port,
            path: "/metrics".to_string(),
        }
    }

    pub fn with_path(mut self, path: impl Into<String>) -> Self {
        self.path = normalize_metrics_path(path.into());
        self
    }

    pub fn disabled() -> Self {
        Self {
            enabled: false,
            address: "127.0.0.1".to_string(),
            port: 0,
            path: "/metrics".to_string(),
        }
    }

    pub fn socket_addr(&self) -> std::result::Result<SocketAddr, std::net::AddrParseError> {
        let ip = self
            .address
            .strip_prefix('[')
            .and_then(|address| address.strip_suffix(']'))
            .unwrap_or(&self.address)
            .parse::<std::net::IpAddr>()?;
        Ok(SocketAddr::new(ip, self.port))
    }

    async fn bind_private(&self) -> Result<PrivateMetricsListener> {
        let address = self.socket_addr().map_err(|_| {
            FlareError::localized(
                ErrorCode::ConfigurationError,
                "invalid private-network metrics address",
            )
        })?;
        let config = ExporterConfig::new(address).map_err(|error| {
            FlareError::localized(ErrorCode::ConfigurationError, error.to_string())
        })?;
        config
            .bind_private()
            .await
            .map_err(|error| FlareError::system(error.to_string()))
    }

    /// 私有段的 `metrics`；不写则关闭。
    pub fn from_metrics(metrics: Option<&crate::config::ServiceMetrics>) -> Self {
        match metrics {
            None => Self::disabled(),
            Some(m) => {
                let config = Self::new(m.listen.ip().to_string(), m.listen.port());
                match &m.path {
                    Some(path) => config.with_path(path.clone()),
                    None => config,
                }
            }
        }
    }
}

impl Default for MetricsEndpointConfig {
    fn default() -> Self {
        Self::disabled()
    }
}

pub(super) fn normalize_metrics_path(path: String) -> String {
    let trimmed = path.trim();
    if trimmed.is_empty() {
        "/metrics".to_string()
    } else if trimmed.starts_with('/') {
        trimmed.to_string()
    } else {
        format!("/{trimmed}")
    }
}

/// 收集 [`REGISTRY`] 与 prometheus 默认注册表的全部指标族，按名称排序。
///
/// 默认注册表以前没有任何出口，注册在那里的指标等于不存在：server-core 的
/// `mq_process_ack_total`/`mq_process_ack_duration_seconds` 就在其中，发布门禁面板与
/// nack/term、死信告警全靠它。默认注册表在 Linux 上还自带进程指标
/// （`process_cpu_seconds_total`、`process_resident_memory_bytes`、`process_open_fds` 等，
/// 依赖本 crate 打开的 `process` 特性），不在 [`REGISTRY`] 再注册一份，免得每次抓取读两遍 /proc。
///
/// 同名指标族只保留 [`REGISTRY`] 的那份：同一名字输出两次会让 Prometheus 整次抓取失败。
pub(super) fn gather_all_registries() -> Vec<prometheus::proto::MetricFamily> {
    let mut families = REGISTRY.gather();
    let own: std::collections::HashSet<String> = families
        .iter()
        .map(|family| family.name().to_string())
        .collect();
    families.extend(
        prometheus::default_registry()
            .gather()
            .into_iter()
            .filter(|family| !own.contains(family.name())),
    );
    families.sort_by(|a, b| a.name().cmp(b.name()));
    families
}

/// 将全部注册表编码为 Prometheus text format（见 [`gather_all_registries`]）。
pub fn encode_prometheus_text() -> std::result::Result<String, prometheus::Error> {
    let encoder = TextEncoder::new();
    let metric_families = gather_all_registries();
    let mut buffer = Vec::new();
    encoder.encode(&metric_families, &mut buffer)?;
    Ok(String::from_utf8_lossy(&buffer).into_owned())
}

pub(super) async fn metrics_handler() -> Response {
    match encode_prometheus_text() {
        Ok(body) => (
            StatusCode::OK,
            [(header::CONTENT_TYPE, prometheus::TEXT_FORMAT)],
            body,
        )
            .into_response(),
        Err(error) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("encode prometheus metrics failed: {error}"),
        )
            .into_response(),
    }
}

/// 启动 private-network Prometheus `/metrics` HTTP 出口。
pub async fn serve_prometheus_metrics(
    config: MetricsEndpointConfig,
    shutdown_rx: oneshot::Receiver<()>,
) -> std::result::Result<(), Box<dyn std::error::Error + Send + Sync>> {
    if !config.enabled {
        let _ = shutdown_rx.await;
        return Ok(());
    }

    let listener = config.bind_private().await?;
    let address = listener.local_addr()?;
    let path = normalize_metrics_path(config.path);
    let app = Router::new().route(&path, get(metrics_handler));

    tracing::info!(
        %address,
        path = %path,
        "Private-network Prometheus metrics endpoint listening"
    );

    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = shutdown_rx.await;
        })
        .await?;

    Ok(())
}

/// 进程身份指标：每个挂了 `/metrics` 的进程至少导出这两条，
/// 抓取目标即使没有业务指标也能区分服务、版本与重启。
pub(super) struct ServiceIdentityMetrics {
    pub(super) info: IntGaugeVec,
    pub(super) start_time_seconds: Gauge,
}

pub(super) static SERVICE_IDENTITY: Lazy<ServiceIdentityMetrics> = Lazy::new(|| {
    let info = IntGaugeVec::new(
        Opts::new(
            "flare_service_info",
            "Flare service identity; value is always 1",
        ),
        &["service", "version"],
    )
    .expect("flare_service_info metric definition is static");
    let start_time_seconds = Gauge::new(
        "flare_service_start_time_seconds",
        "Unix time the service process started serving metrics",
    )
    .expect("flare_service_start_time_seconds metric definition is static");
    let _ = REGISTRY.register(Box::new(info.clone()));
    let _ = REGISTRY.register(Box::new(start_time_seconds.clone()));
    ServiceIdentityMetrics {
        info,
        start_time_seconds,
    }
});

pub(super) fn record_service_identity(service_name: &str) {
    let identity = &*SERVICE_IDENTITY;
    identity
        .info
        .with_label_values(&[service_name, env!("CARGO_PKG_VERSION")])
        .set(1);
    if identity.start_time_seconds.get() == 0.0 {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|elapsed| elapsed.as_secs_f64())
            .unwrap_or_default();
        identity.start_time_seconds.set(now);
    }
}

/// 给运行时挂上 `/metrics` 出口（关闭时原样返回）。
///
/// 共享运行时（`build_service_runtime_plan` / `build_background_service_runtime`）与
/// 自带 HTTP 装配的网关都经这里，保证监听、优雅停机与身份指标一致。
pub fn attach_metrics_endpoint(
    runtime: ServiceRuntime,
    service_name: &str,
    config: MetricsEndpointConfig,
) -> ServiceRuntime {
    if !config.enabled {
        return runtime;
    }
    record_service_identity(service_name);
    runtime.add_spawn_with_shutdown(format!("{service_name}-metrics"), move |shutdown_rx| {
        serve_prometheus_metrics(config, shutdown_rx)
    })
}

/// 同一个监听上再挂 `GET /readyz`（见 [`crate::health::Readiness`]）。
///
/// 收到停机信号后先把就绪状态转为排空（`/readyz` 回 503），等 `drained` 完成（进程关完连接）
/// 再停监听：排空期间负载均衡的探测拿到的是 503，而不是连接被拒。没有独立 HTTP 端口的进程
/// （如信令网关）借指标端口暴露就绪探针。
pub fn attach_metrics_endpoint_with_readiness<D>(
    runtime: ServiceRuntime,
    service_name: &str,
    config: MetricsEndpointConfig,
    readiness: std::sync::Arc<crate::health::Readiness>,
    drained: D,
) -> ServiceRuntime
where
    D: std::future::Future<Output = ()> + Send + 'static,
{
    if !config.enabled {
        return runtime;
    }
    record_service_identity(service_name);
    runtime.add_spawn_with_shutdown(format!("{service_name}-metrics"), move |shutdown_rx| {
        serve_metrics_and_readiness(config, readiness, shutdown_rx, drained)
    })
}

pub(super) async fn serve_metrics_and_readiness<D>(
    config: MetricsEndpointConfig,
    readiness: std::sync::Arc<crate::health::Readiness>,
    shutdown_rx: oneshot::Receiver<()>,
    drained: D,
) -> std::result::Result<(), Box<dyn std::error::Error + Send + Sync>>
where
    D: std::future::Future<Output = ()> + Send + 'static,
{
    let listener = config.bind_private().await?;
    let address = listener.local_addr()?;
    let path = normalize_metrics_path(config.path);
    let app = Router::new()
        .route(&path, get(metrics_handler))
        .merge(crate::health::readyz_router(readiness.clone()));

    tracing::info!(
        %address,
        path = %path,
        "Private-network Prometheus metrics and /readyz endpoint listening"
    );

    axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            let _ = shutdown_rx.await;
            readiness.mark_draining();
            drained.await;
        })
        .await?;

    Ok(())
}
