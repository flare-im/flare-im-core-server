//! `CapabilityService` 与 `Administer` 子命令分发。

mod administer;
pub(crate) mod dispatch_origin;
#[cfg(test)]
mod hook_admin_pg_tests;
#[cfg(test)]
mod hook_executions_pg_tests;
mod hook_management;
mod plugin_package_admin;
mod plugin_registry;
mod registry_management;
mod service;
#[cfg(test)]
mod source_audit_pg_tests;

pub use hook_management::HookManagementGrpcServer;
pub use service::{CapabilityGrpcServer, CapabilityInvocationMetrics, CapabilityMetricsSnapshot};
