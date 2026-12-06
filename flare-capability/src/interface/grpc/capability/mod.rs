//! `CapabilityService` 与 `Administer` 子命令分发。

pub(crate) mod dispatch_origin;
mod hook_management;
mod plugin_package_admin;
mod plugin_registry;
mod registry_management;
mod service;
#[cfg(test)]
mod source_audit_pg_tests;

pub use hook_management::HookManagementGrpcServer;
pub use service::CapabilityGrpcServer;
