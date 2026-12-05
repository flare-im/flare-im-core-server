//! PostgreSQL 写仓储（与 `initial/schema.sql` 对齐）：Hook 配置、能力审计、应用投影与客户端策略、
//! 插件注册表、实体绑定、实体生命周期 outbox、资源调用预算。

pub mod app_projection;
pub mod application_tokens;
pub mod capability_audit;
pub(crate) mod capability_switch;
pub mod client_policy;
pub mod entity_lifecycle;
pub mod hook_config;
pub mod plugin_entity_bindings;
pub mod plugin_registry;
pub mod resource_budget;
