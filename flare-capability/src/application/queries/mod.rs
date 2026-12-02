//! 应用层 **Query**（读路径）：无副作用的投影与目录。

mod capability_catalog;
mod hook_integration;
mod plugin_registry;
mod app_admin;
mod app_versions;

pub use capability_catalog::list_registered_capabilities;
pub use hook_integration::{HookIntegrationChannelDoc, list_hook_integration_channels};
pub use plugin_registry::PluginRegistryQueries;
pub use app_admin::{app_capability_switches, app_runtime};
pub use app_versions::app_projection_versions;
