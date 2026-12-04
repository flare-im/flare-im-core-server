//! 应用层 **Command**（写路径）：跨聚合的用例入口，不含传输细节。

mod app_notice;
mod app_projection;
pub mod application_tokens;
mod client_policy;
mod dispatch_context;
mod plugin_registry;

pub use app_notice::publish_app_notice;
pub use app_projection::apply_app_projection;
pub use client_policy::apply_client_policy;
pub(crate) use dispatch_context::dispatch_context;
pub use plugin_registry::PluginRegistryCommands;
