//! 调外部的端口：插件调用与事件投递、卡片投递、运行时网关、实时推送、资源访问、服务分发、应用通知。

pub mod app_notice;
pub mod capability;
pub mod capability_audit;
pub mod connection_builds;
pub mod hook_probe;
pub mod plugin_card;
pub mod plugin_runtime;
pub mod realtime_delivery;
pub mod resource_access;
pub mod service_dispatch;

pub mod application_tokens;
pub mod plugin_package;
