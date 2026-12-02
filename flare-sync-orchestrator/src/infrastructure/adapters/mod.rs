//! 出站适配器：基于 tonic 的下游客户端，实现 domain 定义的端口 trait；出站 wire 只在这里转换。

mod conversation_mapping_grpc;
mod status_grpc;
mod sync_grpc;

pub use sync_grpc::GrpcSyncAdapters;
