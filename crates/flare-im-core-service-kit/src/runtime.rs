//! Shared runtime assembly helpers for IM service binaries.
//!
//! Service crates should own their business wiring, while this module owns the
//! repeated runtime shell: config path resolution, endpoint selection, default
//! health checks, and graceful health-failure behavior.

use std::env;
use std::net::SocketAddr;

use flare_im_server_runtime::error::{AnyhowContext, Result};
use flare_im_server_runtime_lifecycle::{HealthFailureAction, ServiceRuntime};

use crate::config::{FlareAppConfig, ServiceEndpointConfig, ServiceRuntimeConfig};
use crate::metrics::{MetricsEndpointConfig, attach_metrics_endpoint};

/// Resolved runtime startup contract for one service process.
#[derive(Debug, Clone)]
pub struct ImServiceRuntimePlan {
    pub service_name: String,
    pub address: SocketAddr,
    /// `[services.<name>.metrics]`; disabled when the section is absent.
    pub metrics: MetricsEndpointConfig,
    /// TCP dependency checks (`name=host:port`), shared by runtime health and `/readyz`.
    pub health_targets: Vec<String>,
}

impl ImServiceRuntimePlan {
    /// Build a `ServiceRuntime` with Flare IM's default operational behavior.
    pub fn service_runtime(&self) -> ServiceRuntime {
        let runtime = crate::health::attach_runtime_health_checks(
            ServiceRuntime::new(&self.service_name)
                .with_address(self.address)
                .with_health_failure_action(HealthFailureAction::GracefulShutdown),
            &self.health_targets,
        );
        attach_metrics_endpoint(runtime, &self.service_name, self.metrics.clone())
    }
}

impl ImServiceRuntimePlan {
    /// 监听取私有段的 `listen`，缺省用服务目录的默认端口；服务名取服务目录的发现名。
    pub fn for_service<T: flare_im_server_runtime_config::ServiceSection>(
        tree: &flare_im_server_runtime_config::ConfigTree,
        listen: Option<SocketAddr>,
        metrics: Option<&crate::config::ServiceMetrics>,
    ) -> Self {
        Self {
            service_name: catalog_name::<T>().to_string(),
            address: listen.unwrap_or_else(|| tree.default_listen::<T>()),
            metrics: MetricsEndpointConfig::from_metrics(metrics),
            health_targets: Vec::new(),
        }
    }

    pub fn with_health_targets(mut self, targets: Vec<String>) -> Self {
        self.health_targets = targets;
        self
    }
}

/// 服务目录里 `T::KEY` 的发现名。
pub fn catalog_name<T: flare_im_server_runtime_config::ServiceSection>() -> &'static str {
    crate::config::PRODUCT
        .service(T::KEY)
        .map(|s| s.discovery_name)
        .expect("service section key is in the Core service catalog")
}

/// 后台服务（不监听 gRPC）的运行时，带私有段里可选的 Prometheus 出口。
pub fn background_runtime_for<T: flare_im_server_runtime_config::ServiceSection>(
    metrics: Option<&crate::config::ServiceMetrics>,
) -> ServiceRuntime {
    let name = catalog_name::<T>();
    attach_metrics_endpoint(
        background_service_runtime(name),
        name,
        MetricsEndpointConfig::from_metrics(metrics),
    )
}

/// Build a named background runtime for MQ consumers and workers.
///
/// These services do not listen on a socket or register an address, but they
/// still need a stable runtime name, health checks, and graceful failure policy.
pub fn background_service_runtime(service_name: impl Into<String>) -> ServiceRuntime {
    let service_name = service_name.into();
    crate::health::attach_runtime_health_checks(
        ServiceRuntime::new(service_name.clone())
            .with_health_failure_action(HealthFailureAction::GracefulShutdown),
        &[],
    )
}

/// Build a background runtime from typed service config, including its
/// optional `[services.<name>.metrics]` endpoint.
pub fn build_background_service_runtime(
    app_config: &FlareAppConfig,
    runtime: &ServiceRuntimeConfig,
    fallback_service_name: &str,
) -> Result<ServiceRuntime> {
    let service_config = app_config.compose_service_config(runtime, fallback_service_name);
    let service_name = service_config.service.name;
    let metrics = MetricsEndpointConfig::from_section(&service_name, runtime.metrics.as_ref())?;
    Ok(attach_metrics_endpoint(
        background_service_runtime(service_name.clone()),
        &service_name,
        metrics,
    ))
}

/// Resolve the app config directory used by service binaries.
pub fn resolve_config_path() -> String {
    env::var("FLARE_CORE_CONFIG_PATH")
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| "config".to_string())
}

/// Load the global app config using `FLARE_CORE_CONFIG_PATH` or the standard config directory.
pub fn load_app_config_from_env() -> &'static FlareAppConfig {
    let config_path = resolve_config_path();
    crate::config::load_config(Some(&config_path))
}

/// Resolve a service runtime plan from typed config plus env overrides.
///
/// Precedence:
/// 1. `FLARE_CORE_{env_prefix}_LISTEN` as `host:port`
/// 2. `FLARE_CORE_{env_prefix}_HOST` and `FLARE_CORE_{env_prefix}_PORT`
/// 3. The service's typed `[services.<name>.server]` section
/// 4. Core server address plus the service-specific `default_port`
pub fn build_service_runtime_plan(
    app_config: &FlareAppConfig,
    runtime: &ServiceRuntimeConfig,
    fallback_service_name: &str,
    env_prefix: &str,
    default_port: u16,
) -> Result<ImServiceRuntimePlan> {
    let service_config = app_config.compose_service_config(runtime, fallback_service_name);
    let address = resolve_service_address(
        &app_config.core.server.address,
        app_config.core.server.port,
        runtime.server.as_ref(),
        env_prefix,
        default_port,
        |key| env::var(key).ok(),
    )?;

    let service_name = service_config.service.name;
    let metrics = MetricsEndpointConfig::from_section(&service_name, runtime.metrics.as_ref())?;

    Ok(ImServiceRuntimePlan {
        service_name,
        address,
        metrics,
        health_targets: Vec::new(),
    })
}

fn resolve_service_address<F>(
    core_address: &str,
    core_port: u16,
    runtime_server: Option<&ServiceEndpointConfig>,
    env_prefix: &str,
    default_port: u16,
    env_value: F,
) -> Result<SocketAddr>
where
    F: Fn(&str) -> Option<String>,
{
    let host_key = format!("FLARE_CORE_{env_prefix}_HOST");
    let listen_key = format!("FLARE_CORE_{env_prefix}_LISTEN");
    let port_key = format!("FLARE_CORE_{env_prefix}_PORT");

    if let Some(listen) = env_value(&listen_key)
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
    {
        return listen
            .parse()
            .with_context(|| format!("invalid {listen_key}: {listen}"));
    }

    let configured_host = runtime_server
        .and_then(|server| server.address.as_ref())
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty());
    let configured_port = runtime_server.and_then(|server| server.port);

    let host = env_value(&host_key)
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
        .or(configured_host)
        .unwrap_or_else(|| core_address.to_string());

    let port = match env_value(&port_key)
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
    {
        Some(value) => value
            .parse::<u16>()
            .with_context(|| format!("invalid {port_key}: {value}"))?,
        None => configured_port.unwrap_or({
            if default_port == 0 {
                core_port
            } else {
                default_port
            }
        }),
    };

    format!("{host}:{port}")
        .parse()
        .with_context(|| format!("invalid service address: {host}:{port}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn typed_service_endpoint_overrides_core_default_address() {
        let runtime_server = ServiceEndpointConfig {
            address: Some("127.0.0.1".to_string()),
            port: Some(60084),
        };

        let address = resolve_service_address(
            "0.0.0.0",
            50051,
            Some(&runtime_server),
            "SYNC_ORCHESTRATOR",
            60084,
            |_| None,
        )
        .expect("address should resolve");

        assert_eq!(address.to_string(), "127.0.0.1:60084");
    }

    #[test]
    fn env_endpoint_overrides_typed_service_endpoint() {
        let runtime_server = ServiceEndpointConfig {
            address: Some("127.0.0.1".to_string()),
            port: Some(60084),
        };

        let address = resolve_service_address(
            "0.0.0.0",
            50051,
            Some(&runtime_server),
            "SYNC_ORCHESTRATOR",
            60084,
            |key| match key {
                "FLARE_CORE_SYNC_ORCHESTRATOR_HOST" => Some("0.0.0.0".to_string()),
                "FLARE_CORE_SYNC_ORCHESTRATOR_PORT" => Some("61084".to_string()),
                _ => None,
            },
        )
        .expect("address should resolve");

        assert_eq!(address.to_string(), "0.0.0.0:61084");
    }

    #[test]
    fn missing_service_port_uses_service_default_not_core_port() {
        let address =
            resolve_service_address("0.0.0.0", 50051, None, "SYNC_ORCHESTRATOR", 60084, |_| None)
                .expect("address should resolve");

        assert_eq!(address.to_string(), "0.0.0.0:60084");
    }

    #[test]
    fn invalid_env_port_is_rejected() {
        let error =
            resolve_service_address("0.0.0.0", 50051, None, "SYNC_ORCHESTRATOR", 60084, |key| {
                (key == "FLARE_CORE_SYNC_ORCHESTRATOR_PORT").then(|| "nope".to_string())
            })
            .expect_err("invalid env port should fail");

        assert!(
            error
                .to_string()
                .contains("invalid FLARE_CORE_SYNC_ORCHESTRATOR_PORT"),
            "unexpected error: {error}"
        );
    }

    #[test]
    fn listen_env_overrides_host_port_and_typed_service_endpoint() {
        let runtime_server = ServiceEndpointConfig {
            address: Some("127.0.0.1".to_string()),
            port: Some(50090),
        };

        let address = resolve_service_address(
            "0.0.0.0",
            50051,
            Some(&runtime_server),
            "PUSH_PROXY",
            50090,
            |key| match key {
                "FLARE_CORE_PUSH_PROXY_LISTEN" => Some("0.0.0.0:61090".to_string()),
                "FLARE_CORE_PUSH_PROXY_HOST" => Some("127.0.0.1".to_string()),
                "FLARE_CORE_PUSH_PROXY_PORT" => Some("50090".to_string()),
                _ => None,
            },
        )
        .expect("listen address should resolve");

        assert_eq!(address.to_string(), "0.0.0.0:61090");
    }
}
