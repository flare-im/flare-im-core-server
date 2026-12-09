//! 应用层 **Command**（写路径）：跨聚合的用例入口，不含传输细节。

pub mod app_notice;
pub mod application_tokens;
pub mod capability_dispatch;
mod dispatch_context;
pub mod hook_config;
mod plugin_registry;
pub mod realtime;

pub(crate) use dispatch_context::{DispatchUserToken, dispatch_context};
pub use plugin_registry::PluginRegistryCommands;
