//! gRPC：`ExecuteSync` 与 DATA 信道共用 `flare.common.v1.Sync` / `SyncRes`。
//!
//! 仅编排 **IM 域**（会话、消息、事件、成员）；业务目录数据（联系人、群目录等）走业务网关。

use std::sync::Arc;

use flare_grpc_proto::sync::sync_service_server::SyncService;
use flare_im_core_contracts::utils::require_user_id_from_context;
use flare_im_server_runtime::error::grpc::IntoGrpc;
use flare_im_server_runtime::utils::extract_ctx_from_request_opt;
use flare_proto::common::{Sync, SyncRes};
use tonic::{Request, Response, Status};

use crate::application::handlers::SyncOrchestrationHandler;
use crate::domain::ports::MemorySyncCursorCache;
use crate::infrastructure::rpc::SyncInfra;

/// gRPC 入口：`user_id` 仅从认证上下文读取。
pub struct SyncOrchestratorGrpcHandler {
    inner: Arc<SyncOrchestrationHandler<SyncInfra>>,
}

impl SyncOrchestratorGrpcHandler {
    pub fn new() -> Self {
        let cache = Arc::new(MemorySyncCursorCache::new());
        let infra = Arc::new(SyncInfra);
        let inner = Arc::new(SyncOrchestrationHandler::new(infra, cache));
        Self { inner }
    }
}

impl Default for SyncOrchestratorGrpcHandler {
    fn default() -> Self {
        Self::new()
    }
}

#[tonic::async_trait]
impl SyncService for SyncOrchestratorGrpcHandler {
    async fn execute_sync(&self, request: Request<Sync>) -> Result<Response<SyncRes>, Status> {
        // Only the verified context the read boundary attached; no fallback to a root context.
        let ctx = extract_ctx_from_request_opt(&request)
            .filter(|ctx| {
                ctx.get_data::<flare_im_server_runtime::VerifiedContext>()
                    .is_some()
            })
            .ok_or_else(|| Status::unauthenticated("signed context required"))?;
        let sync = request.into_inner();
        let user_id = require_user_id_from_context(&ctx).map_err(Status::unauthenticated)?;
        let res = self
            .inner
            .execute_sync(&ctx, &user_id, sync)
            .await
            .into_grpc()?;
        Ok(Response::new(res))
    }
}
