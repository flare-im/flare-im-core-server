//! Shared runtime assembly helpers for IM service binaries.
//!
//! Service crates own their business wiring; this module owns the repeated runtime shell:
//! the listen address and name from the service catalog, health checks, metrics and the
//! graceful health-failure behavior.

use std::net::SocketAddr;

use flare_im_server_runtime::lifecycle::{HealthFailureAction, ServiceRuntime};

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
    pub fn for_service<T: flare_im_server_runtime::config::ServiceSection>(
        tree: &flare_im_server_runtime::config::ConfigTree,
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
pub fn catalog_name<T: flare_im_server_runtime::config::ServiceSection>() -> &'static str {
    crate::config::PRODUCT
        .service(T::KEY)
        .map(|s| s.discovery_name)
        .expect("service section key is in the Core service catalog")
}

/// 后台服务（不监听 gRPC）的运行时，带私有段里可选的 Prometheus 出口。
pub fn background_runtime_for<T: flare_im_server_runtime::config::ServiceSection>(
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

#[cfg(test)]
mod tests {
    use super::*;
    use flare_im_server_runtime::config::{ConfigArgs, ConfigTree};

    #[derive(serde::Deserialize)]
    struct Conversation {}
    impl flare_im_server_runtime::config::Validate for Conversation {}
    impl flare_im_server_runtime::config::ServiceSection for Conversation {
        const KEY: &'static str = "conversation";
    }

    #[test]
    fn plan_defaults_to_the_catalog_port_and_discovery_name() {
        let tree = ConfigTree::from_sources(&crate::config::PRODUCT, &ConfigArgs::default(), [])
            .expect("defaults load");
        let plan = ImServiceRuntimePlan::for_service::<Conversation>(&tree, None, None);
        assert_eq!(plan.service_name, "flare-conversation");
        assert_eq!(plan.address.to_string(), "0.0.0.0:50090");
        let listen = "127.0.0.1:61090".parse().unwrap();
        let plan = ImServiceRuntimePlan::for_service::<Conversation>(&tree, Some(listen), None);
        assert_eq!(plan.address, listen);
    }
}
