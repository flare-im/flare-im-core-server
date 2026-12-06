//! 应用层 **Query**（读路径）：无副作用的投影与目录。

mod capability_catalog;
pub mod connection_builds;
pub mod hook_config;
mod hook_integration;
mod plugin_registry;

pub use capability_catalog::list_registered_capabilities;
pub use hook_integration::{HookIntegrationChannelDoc, list_hook_integration_channels};
pub use plugin_registry::PluginRegistryQueries;
