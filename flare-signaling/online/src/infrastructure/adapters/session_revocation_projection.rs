//! 身份会话吊销投影：经 Capability `ApplicationTokenProjectionService` 记录吊销。

use std::time::Duration;

use flare_im_core_protocol_grpc::auth_revoke::RevokeIdentitySessionsRequest;
use flare_im_core_protocol_grpc::control::application_token_projection_service_client::ApplicationTokenProjectionServiceClient;
use flare_im_server_runtime::error::{ErrorCode, FlareError, Result};
use flare_im_server_runtime::grpc::middleware::signed_context::SIGNED_CONTEXT_HEADER;
use tonic::{Request, Status, transport::Channel};

use crate::domain::ports::{SessionRevocation, SessionRevocationProjection};

pub struct GrpcSessionRevocationProjection {
    capability: Channel,
}

impl GrpcSessionRevocationProjection {
    pub fn new(capability: Channel) -> Self {
        Self { capability }
    }
}

#[async_trait::async_trait]
impl SessionRevocationProjection for GrpcSessionRevocationProjection {
    async fn record(&self, revocation: &SessionRevocation) -> Result<()> {
        let proof = revocation.signed_context.parse().map_err(|_| {
            FlareError::localized(
                ErrorCode::AuthenticationRequired,
                "identity revocation context required",
            )
        })?;
        let mut projection = Request::new(RevokeIdentitySessionsRequest {
            user_id: revocation.user_id.clone(),
            revocation_id: revocation.revocation_id.clone(),
            cutoff_ms: revocation.cutoff_ms,
            session_ids: revocation.session_ids.clone(),
        });
        projection
            .metadata_mut()
            .insert(SIGNED_CONTEXT_HEADER, proof);
        projection.set_timeout(Duration::from_secs(1));
        ApplicationTokenProjectionServiceClient::new(self.capability.clone())
            .record_session_revocation(projection)
            .await
            .map(|_| ())
            .map_err(projection_error)
    }
}

/// 保留 Capability 的错误分类：带结构化详情的按详情还原，没有详情的按 gRPC 码映射。
fn projection_error(status: Status) -> FlareError {
    if !status.details().is_empty()
        && let Some(detail) = flare_im_server_runtime::error::grpc::decode_error_detail(&status)
        && ErrorCode::from_u32(detail.code.max(0) as u32).is_some()
    {
        return flare_im_server_runtime::error::from_error_detail(&detail);
    }
    let code = match status.code() {
        tonic::Code::PermissionDenied => ErrorCode::PermissionDenied,
        tonic::Code::Unauthenticated => ErrorCode::AuthenticationRequired,
        tonic::Code::InvalidArgument | tonic::Code::OutOfRange => ErrorCode::InvalidParameter,
        tonic::Code::Unavailable => ErrorCode::ServiceUnavailable,
        tonic::Code::DeadlineExceeded => ErrorCode::OperationTimeout,
        tonic::Code::ResourceExhausted => ErrorCode::ResourceExhausted,
        _ => ErrorCode::OperationFailed,
    };
    FlareError::localized(code, status.message())
}
