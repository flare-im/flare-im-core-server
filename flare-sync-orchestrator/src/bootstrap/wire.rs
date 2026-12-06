//! 装配：Redis 版本索引客户端 → 出站适配器 → 同步编排 handler → gRPC 入口。

use std::sync::Arc;
use std::time::Duration;

use tracing::warn;

use super::config::SyncOrchestratorConfig;
use crate::application::handlers::SyncOrchestrationHandler;
use crate::domain::ports::MemorySyncCursorCache;
use crate::infrastructure::adapters::GrpcSyncAdapters;
use crate::interface::grpc::SyncOrchestratorGrpcHandler;

/// 会话版本索引的 Redis；未配置或地址无效时不给版本提示。
fn version_index_redis(url: Option<&str>) -> Option<Arc<redis::Client>> {
    match redis::Client::open(url?) {
        Ok(client) => Some(Arc::new(client)),
        Err(error) => {
            warn!(error = %error, "invalid sync orchestrator version index Redis URL");
            None
        }
    }
}

pub fn sync_grpc_handler(
    config: &SyncOrchestratorConfig,
    consul: &flare_im_core_service_kit::discovery::ConsulAgent,
) -> SyncOrchestratorGrpcHandler<GrpcSyncAdapters> {
    let section = &config.section;
    let infra = Arc::new(GrpcSyncAdapters::new(
        version_index_redis(config.version_index_redis_url.as_deref()),
        consul.clone(),
        Arc::new(config.registry.clone()),
    ));
    let handler = SyncOrchestrationHandler::new(
        infra,
        Arc::new(MemorySyncCursorCache::with_capacity(
            section.cursor_cache_capacity,
        )),
    )
    .with_bootstrap_page_cache_ttl(Duration::from_millis(section.bootstrap_page_cache_ttl_ms));
    SyncOrchestratorGrpcHandler::new(Arc::new(handler))
}
