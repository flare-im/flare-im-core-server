//! [`ISyncPort`] → sync-orchestrator `ExecuteSync`，**不读** `Sync` 内容：只补全 `device_id`、
//! 把 `SyncRes` 包成 DATA 回包，并从应答里取出写成的设置版本。

use std::sync::Arc;

use async_trait::async_trait;
use flare_im_core_contracts::Ctx;
use flare_im_core_contracts::request_context::require_user_id_from_context;
use flare_im_core_protocol_grpc_types::common::data_packet::Payload as DataPayload;
use flare_im_core_protocol_grpc_types::common::sync_res::Payload as SyncResPayload;
use flare_im_core_protocol_grpc_types::common::{DataPacket, Sync, SyncRes};
use flare_im_server_runtime::SignedContextSigner;
use flare_im_server_runtime::error::{ErrorCode as ServerErrorCode, FlareError};
use prost::Message;
use tonic::Status;

use crate::domain::aggregate::{SettingsWritten, SyncForwarded};
use crate::domain::ports::ISyncPort;

use super::storage_sync_grpc_pool::StorageSyncGrpcPool;

pub struct StorageSyncPort {
    pool: Arc<StorageSyncGrpcPool>,
    /// 代已认证连接签同步请求的 `x-flare-ctx`；sync-orchestrator 验签后把它原样转发给会话与
    /// Storage Reader 的读接口。
    signer: SignedContextSigner,
}

impl StorageSyncPort {
    pub fn new(pool: Arc<StorageSyncGrpcPool>, signer: SignedContextSigner) -> Self {
        Self { pool, signer }
    }
}

#[async_trait]
impl ISyncPort for StorageSyncPort {
    async fn forward_sync(
        &self,
        tx: &Ctx,
        body: Vec<u8>,
    ) -> flare_im_server_runtime::error::Result<SyncForwarded> {
        let mut sync = Sync::decode(body.as_slice()).map_err(|e| {
            FlareError::localized(ServerErrorCode::InvalidParameter, format!("sync: {e}"))
        })?;
        if sync.device_id.is_empty() {
            sync.device_id = tx.device_id().map(str::to_string).unwrap_or_default();
        }
        let _ = require_user_id_from_context(tx)
            .map_err(|s| flare_im_server_runtime::error::FlareError::system(s.to_string()))?;
        let mut client = self.pool.ensure_sync_client().await.map_err(|e| {
            flare_im_server_runtime::error::FlareError::system(format!("sync client: {e}"))
        })?;
        let request =
            crate::infrastructure::adapters::connection_context::signed_connection_request(
                sync,
                tx,
                &self.signer,
            )?;
        let res = client
            .execute_sync(request)
            .await
            .map_err(sync_rpc_error)?
            .into_inner();
        let settings_written = settings_written(&res);
        Ok(SyncForwarded {
            reply: DataPacket {
                payload: Some(DataPayload::SyncResponse(res)),
            }
            .encode_to_vec(),
            settings_written,
        })
    }
}

/// 应答里写成的设置：用户级通知设置或会话个人设置；不带设置的应答不算。
fn settings_written(res: &SyncRes) -> Option<SettingsWritten> {
    match res.payload.as_ref()? {
        SyncResPayload::UserNotificationSettings(res) => Some(SettingsWritten::User {
            version: res.settings.as_ref()?.settings_version,
        }),
        SyncResPayload::ConversationUserSettings(res) => {
            let settings = res.settings.as_ref()?;
            Some(SettingsWritten::Conversation {
                version: settings.settings_version,
                notify_all: settings.notify_all,
            })
        }
        _ => None,
    }
}

/// Preserve downstream classifications, not their display strings. Structured internal
/// ErrorDetail is authoritative; legacy peers without details retain the gRPC code.
fn sync_rpc_error(status: Status) -> flare_im_server_runtime::error::FlareError {
    use flare_im_server_runtime::error::{ErrorCode, FlareError};
    if !status.details().is_empty()
        && let Some(detail) = flare_im_server_runtime::error::grpc::decode_error_detail(&status)
        && ErrorCode::from_u32(detail.code.max(0) as u32).is_some()
    {
        return flare_im_server_runtime::error::from_error_detail(&detail);
    }
    let code = match status.code() {
        tonic::Code::PermissionDenied => ErrorCode::PermissionDenied,
        tonic::Code::Unauthenticated => ErrorCode::AuthenticationRequired,
        tonic::Code::NotFound => ErrorCode::MessageNotFound,
        tonic::Code::InvalidArgument | tonic::Code::OutOfRange => ErrorCode::InvalidParameter,
        tonic::Code::Unavailable => ErrorCode::ServiceUnavailable,
        tonic::Code::DeadlineExceeded => ErrorCode::OperationTimeout,
        tonic::Code::ResourceExhausted => ErrorCode::ResourceExhausted,
        tonic::Code::Unimplemented => ErrorCode::OperationNotSupported,
        tonic::Code::Cancelled
        | tonic::Code::Aborted
        | tonic::Code::AlreadyExists
        | tonic::Code::FailedPrecondition => ErrorCode::OperationFailed,
        _ => ErrorCode::InternalError,
    };
    FlareError::localized(code, status.message())
}

#[cfg(test)]
mod tests {
    use super::*;
    use flare_im_server_runtime::error::{ErrorCode, FlareError};

    #[test]
    fn settings_written_comes_only_from_a_settings_answer_that_carries_settings() {
        let user = SyncRes {
            payload: Some(SyncResPayload::UserNotificationSettings(
                flare_im_core_protocol_grpc_types::common::UserNotificationSettingsSyncRes {
                    settings: Some(
                        flare_im_core_protocol_grpc_types::common::UserNotificationSettings {
                            settings_version: 6,
                            ..Default::default()
                        },
                    ),
                },
            )),
        };
        assert_eq!(
            settings_written(&user),
            Some(SettingsWritten::User { version: 6 })
        );
        let conversation = SyncRes {
            payload: Some(SyncResPayload::ConversationUserSettings(
                flare_im_core_protocol_grpc_types::common::ConversationUserSettingsSyncRes {
                    settings: Some(
                        flare_im_core_protocol_grpc_types::common::ConversationUserSettings {
                            settings_version: 9,
                            notify_all: true,
                            ..Default::default()
                        },
                    ),
                },
            )),
        };
        assert_eq!(
            settings_written(&conversation),
            Some(SettingsWritten::Conversation {
                version: 9,
                notify_all: true
            })
        );
        let without_settings = SyncRes {
            payload: Some(SyncResPayload::UserNotificationSettings(
                flare_im_core_protocol_grpc_types::common::UserNotificationSettingsSyncRes {
                    settings: None,
                },
            )),
        };
        assert_eq!(settings_written(&without_settings), None);
        assert_eq!(settings_written(&SyncRes::default()), None);
    }

    #[test]
    fn sync_rpc_error_preserves_permission_denied_with_and_without_details() {
        for status in [
            Status::permission_denied("conversation access denied"),
            Status::from(FlareError::localized(
                ErrorCode::PermissionDenied,
                "conversation access denied",
            )),
        ] {
            let error = sync_rpc_error(status);
            assert_eq!(error.code(), Some(ErrorCode::PermissionDenied));
            assert_eq!(error.reason(), "conversation access denied");
        }
    }

    #[test]
    fn sync_rpc_error_does_not_turn_dependency_failures_into_denials() {
        for (status, expected) in [
            (
                Status::unavailable("dependency unavailable"),
                ErrorCode::ServiceUnavailable,
            ),
            (
                Status::deadline_exceeded("dependency timeout"),
                ErrorCode::OperationTimeout,
            ),
            (
                Status::invalid_argument("invalid target"),
                ErrorCode::InvalidParameter,
            ),
        ] {
            let error = sync_rpc_error(status);
            assert_eq!(error.code(), Some(expected));
        }
    }

    #[test]
    fn sync_rpc_error_unknown_detail_falls_back_to_grpc_not_display_text() {
        let detail = flare_im_core_protocol_grpc_types::common::ErrorDetail {
            code: 123_456,
            reason: "PermissionDenied".into(),
            message: "PermissionDenied".into(),
            ..Default::default()
        };
        let status =
            flare_im_server_runtime::error::grpc::build_status(tonic::Code::Unavailable, detail);
        assert_eq!(
            sync_rpc_error(status).code(),
            Some(ErrorCode::ServiceUnavailable)
        );
        assert_eq!(
            sync_rpc_error(Status::internal("PermissionDenied")).code(),
            Some(ErrorCode::InternalError),
        );
    }
}
