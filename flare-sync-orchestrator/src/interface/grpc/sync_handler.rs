//! gRPC：`ExecuteSync` 与 DATA 信道共用 `flare.common.v1.Sync` / `SyncRes`。
//!
//! 仅编排 **IM 域**（会话、消息、事件、成员）；业务目录数据（联系人、群目录等）走业务网关。

use std::sync::Arc;

use flare_im_core_contracts::request_context::require_user_id_from_context;
use flare_im_core_protocol_grpc::sync::sync_service_server::SyncService;
use flare_im_core_protocol_grpc_types::common::{Sync as WireSync, SyncRes};
use flare_im_server_runtime::error::grpc::IntoGrpc;
use flare_im_server_runtime::extract_ctx_from_request_opt;
use tonic::{Request, Response, Status};

use crate::application::handlers::SyncOrchestrationHandler;
use crate::application::queries::sync::SyncRequest;
use crate::domain::ports::{
    ConversationEventReadPort, ConversationSyncPort, ConversationVersionIndexPort, StorageReadPort,
};

/// gRPC 入口：`user_id` 仅从认证上下文读取；具体适配器由 bootstrap 选定。
pub struct SyncOrchestratorGrpcHandler<I>
where
    I: ConversationSyncPort
        + StorageReadPort
        + ConversationEventReadPort
        + ConversationVersionIndexPort
        + Send
        + Sync,
{
    inner: Arc<SyncOrchestrationHandler<I>>,
}

impl<I> SyncOrchestratorGrpcHandler<I>
where
    I: ConversationSyncPort
        + StorageReadPort
        + ConversationEventReadPort
        + ConversationVersionIndexPort
        + Send
        + Sync,
{
    pub fn new(inner: Arc<SyncOrchestrationHandler<I>>) -> Self {
        Self { inner }
    }
}

#[tonic::async_trait]
impl<I> SyncService for SyncOrchestratorGrpcHandler<I>
where
    I: ConversationSyncPort
        + StorageReadPort
        + ConversationEventReadPort
        + ConversationVersionIndexPort
        + Send
        + Sync
        + 'static,
{
    async fn execute_sync(&self, request: Request<WireSync>) -> Result<Response<SyncRes>, Status> {
        // Only the verified context the read boundary attached; no fallback to a root context.
        let ctx = extract_ctx_from_request_opt(&request)
            .filter(|ctx| {
                ctx.get_data::<flare_im_server_runtime::VerifiedContext>()
                    .is_some()
            })
            .ok_or_else(|| Status::unauthenticated("signed context required"))?;
        let user_id = require_user_id_from_context(&ctx).map_err(Status::unauthenticated)?;
        let sync = SyncRequest::try_from(request.into_inner()).into_grpc()?;
        let reply = self
            .inner
            .execute_sync(&ctx, &user_id, sync)
            .await
            .into_grpc()?;
        Ok(Response::new(SyncRes::try_from(reply).into_grpc()?))
    }
}
