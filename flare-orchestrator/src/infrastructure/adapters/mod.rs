//! 端口实现：会话服务、Storage Reader 的 gRPC 读，Redis 存储，共享序号分配器。

pub mod conversation_membership_grpc;
pub mod message_targets_grpc;
pub mod read_watermark_redis;
pub mod retention_redis;
mod sequence_allocator_seq;
pub mod user_sync_compensation_redis;
pub mod user_sync_index_redis;
