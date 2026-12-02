//! 端口实现：设备绑定与闸门状态（推送 Redis）、会话服务与 Storage Reader 的读接口（gRPC）、
//! 任务发布（MQ），以及出站 wire 的转换。

pub mod device_binding_redis;
pub mod device_signals_redis;
pub mod gate_keys_redis;
pub mod gate_store_memory;
pub mod gate_store_redis;
pub mod message_lookup_grpc;
pub mod notify_policy_grpc;
pub mod online_status_grpc;
pub mod push_envelope_codec;
mod push_payload_codec;
pub mod push_task_mq;
pub(crate) mod read_request_grpc;
pub mod recent_unread_grpc;
pub mod user_notify_settings_grpc;

pub use device_binding_redis::{CachedDeviceBindings, RedisDeviceBindingRegistry};
pub use device_signals_redis::RedisDeviceSignals;
pub use gate_keys_redis::GateKeys;
pub use gate_store_memory::MemoryGateStore;
pub use gate_store_redis::RedisGateStore;
pub use message_lookup_grpc::StorageMessageLookup;
pub use notify_policy_grpc::ConversationNotifyPolicy;
pub use push_payload_codec::GatewayPushPayloadCodec;
#[cfg(test)]
pub use push_payload_codec::fixtures;
pub use recent_unread_grpc::ConversationRecentUnread;
pub use user_notify_settings_grpc::{CachedUserNotifySettings, ConversationUserNotifySettings};
