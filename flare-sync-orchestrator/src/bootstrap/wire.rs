//! 装配：Redis 版本索引客户端 → 出站适配器 → 同步编排 handler → gRPC 入口。

use std::sync::Arc;

use tracing::warn;

use crate::application::handlers::SyncOrchestrationHandler;
use crate::domain::ports::MemorySyncCursorCache;
use crate::infrastructure::adapters::GrpcSyncAdapters;
use crate::interface::grpc::SyncOrchestratorGrpcHandler;

/// 会话版本索引的 Redis；未配置或地址无效时不给版本提示。
fn version_index_redis() -> Option<Arc<redis::Client>> {
    let url = std::env::var("FLARE_CORE_SYNC_ORCHESTRATOR_REDIS_URL").ok()?;
    match redis::Client::open(url.as_str()) {
        Ok(client) => Some(Arc::new(client)),
        Err(error) => {
            warn!(error = %error, "invalid sync orchestrator Redis URL");
            None
        }
    }
}

pub fn sync_grpc_handler(
    consul: &flare_im_core_service_kit::discovery::ConsulAgent,
) -> SyncOrchestratorGrpcHandler {
    let infra = Arc::new(GrpcSyncAdapters::new(
        version_index_redis(),
        // 进程级 gRPC 通道解析器。
        Arc::new(flare_im_core_service_kit::discovery::GrpcChannelResolver::new(consul.clone())),
    ));
    let handler = SyncOrchestrationHandler::new(infra, Arc::new(MemorySyncCursorCache::new()));
    SyncOrchestratorGrpcHandler::new(Arc::new(handler))
}
