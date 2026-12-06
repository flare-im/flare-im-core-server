//! 命令侧 handler：能力分发、插件调用与卡片、共享状态、运行时收敛、各 outbox 的后台投递。

pub mod admin_dispatch;
pub mod app_notice;
pub mod app_notice_relay;
pub mod app_projection;
pub mod application_token_material;
pub mod capability_dispatch;
pub mod capability_switch;
pub mod entity_lifecycle;
pub mod extension_operations;
pub mod hook_config;
pub mod hook_retention;
#[cfg(test)]
mod message_event_activation_pg_tests;
pub mod message_events;
pub mod plugin_admin;
pub mod plugin_card;
pub mod plugin_reconcile;
pub mod plugin_registry;
pub mod plugin_route_book;
pub mod plugin_state;
pub mod realtime;
pub(crate) mod remote_dispatch;
pub mod resource_bridge;
#[cfg(test)]
mod resource_bridge_realtime_tests;
#[cfg(test)]
pub(crate) mod resource_bridge_tests;
#[cfg(test)]
mod resource_bridge_write_tests;
