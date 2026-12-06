//! 能力服务调用外部系统的适配器。

pub mod capability;
pub mod capability_runtime_config;
pub mod hook_probe;
pub mod plugin_card_ingest;
pub mod plugin_config_cipher_aes;
pub mod plugin_event_grpc;
pub mod plugin_invocation_grpc;
pub mod plugin_runtime;
pub mod plugin_state_events;
#[cfg(test)]
pub(crate) mod plugin_test_server;
pub mod realtime_push;
pub mod redis_app_notices;
pub mod redis_connection_builds;
pub mod redis_token_revocation;
pub mod resource_access;

pub mod plugin_package_s3;
