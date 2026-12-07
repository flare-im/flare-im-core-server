//! `UserNotificationSettingsService`：调用者本人的用户级通知设置（读与部分更新）。
//!
//! 客户端经 IM 链路发 `Sync.user_notification_settings` / `Sync.get_user_notification_settings`，
//! 网关代签用户上下文，同步编排原样转发到这里。边界
//! （[`super::signed_notification_settings_service`]）只放行用户身份，处理器再核对一次：上下文里
//! 带了身份就必须是用户；读写的永远是上下文里的用户本人，请求不带 user_id 与 app_id。

use flare_im_core_protocol_grpc::conversation::user_notification_settings_service_server::UserNotificationSettingsService;
use flare_im_core_protocol_grpc::conversation::{
    GetUserNotificationSettingsRequest, GetUserNotificationSettingsResponse,
    UpdateUserNotificationSettingsRequest, UpdateUserNotificationSettingsResponse,
};
use flare_im_server_runtime::context::{ActorType, Context};
use flare_im_server_runtime::error::grpc::IntoGrpc;
use flare_im_server_runtime::require_ctx_from_request;
use tonic::{Request, Response, Status};

use super::ConversationGrpcHandler;
use crate::application::handlers::ConversationAdapters;

/// 只有用户本人能读写自己的设置：服务、管理员、系统身份都没有「本人」。
fn require_user_caller(ctx: &Context) -> Result<(), Status> {
    let user = ctx
        .actor()
        .is_none_or(|actor| actor.actor_type == ActorType::User);
    if user {
        Ok(())
    } else {
        Err(Status::permission_denied(
            "only the user may read or change their own notification settings",
        ))
    }
}

#[tonic::async_trait]
impl<A: ConversationAdapters> UserNotificationSettingsService for ConversationGrpcHandler<A> {
    async fn get_user_notification_settings(
        &self,
        request: Request<GetUserNotificationSettingsRequest>,
    ) -> Result<Response<GetUserNotificationSettingsResponse>, Status> {
        let ctx = require_ctx_from_request(&request)?;
        require_user_caller(&ctx)?;
        let settings = self
            .query_handler
            .handle_get_user_notification_settings(&ctx)
            .await
            .into_grpc()?;
        Ok(Response::new(GetUserNotificationSettingsResponse {
            settings: Some(settings.into()),
        }))
    }

    async fn update_user_notification_settings(
        &self,
        request: Request<UpdateUserNotificationSettingsRequest>,
    ) -> Result<Response<UpdateUserNotificationSettingsResponse>, Status> {
        let ctx = require_ctx_from_request(&request)?;
        require_user_caller(&ctx)?;
        let settings = self
            .command_handler
            .handle_update_user_notification_settings(&ctx, request.into_inner().into())
            .await
            .into_grpc()?;
        Ok(Response::new(UpdateUserNotificationSettingsResponse {
            settings: Some(settings.into()),
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flare_im_server_runtime::context::ActorContext;

    fn with_actor(actor_type: ActorType) -> Context {
        Context::with_request_id("req-settings")
            .with_app_id("app-a")
            .with_user_id("alice")
            .with_actor(ActorContext::new("alice").with_type(actor_type))
    }

    /// 用户（含不带身份类型的旧调用）能读写自己的设置；服务、管理员、系统身份一律拒绝。
    #[test]
    fn only_the_user_reads_or_writes_their_own_settings() {
        assert!(require_user_caller(&with_actor(ActorType::User)).is_ok());
        let legacy = Context::with_request_id("req-settings")
            .with_app_id("app-a")
            .with_user_id("alice");
        assert!(require_user_caller(&legacy).is_ok());
        for other in [ActorType::Service, ActorType::AppAdmin, ActorType::System] {
            assert_eq!(
                require_user_caller(&with_actor(other)).unwrap_err().code(),
                tonic::Code::PermissionDenied
            );
        }
    }
}
