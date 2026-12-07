//! `ConversationInternalReadService`：Cell 内服务以自己的身份**按用户**读（只读）。
//!
//! 请求体里的 `user_id`（或 `user_ids`、`conversation_id`）说的是读谁的数据，不是谁在读，所以
//! 调用者只能是服务：边界
//! （[`super::signed_internal_read_service`]）一律要求签名并且只放行服务身份，处理器再按上下文里
//! 的身份核对一次——它被挂到别的边界后面时也不会向用户敞开。应用只取上下文（来自签名），
//! 请求不带应用。

use flare_im_core_protocol_grpc::conversation::conversation_internal_read_service_server::ConversationInternalReadService;
use flare_im_core_protocol_grpc::conversation::{
    BatchGetUserNotificationSettingsRequest, BatchGetUserNotificationSettingsResponse,
    ListNotificationSubscribersRequest, ListNotificationSubscribersResponse,
    ListRecentUnreadConversationsRequest, ListRecentUnreadConversationsResponse,
};
use flare_im_server_runtime::context::{ActorType, Context};
use flare_im_server_runtime::error::grpc::IntoGrpc;
use flare_im_server_runtime::require_ctx_from_request;
use tonic::{Request, Response, Status};

use super::ConversationGrpcHandler;
use crate::application::handlers::ConversationAdapters;

/// 调用者必须是服务身份。与成员读放行内部服务的判定一样看上下文里的 actor，但这里**只**认
/// 服务：没有身份、用户、管理员一律拒绝。
fn require_service_caller(ctx: &Context) -> Result<(), Status> {
    let service = ctx
        .actor()
        .is_some_and(|actor| actor.actor_type == ActorType::Service);
    if service {
        Ok(())
    } else {
        Err(Status::permission_denied(
            "only a Cell service may read conversations on behalf of a user",
        ))
    }
}

#[tonic::async_trait]
impl<A: ConversationAdapters> ConversationInternalReadService for ConversationGrpcHandler<A> {
    async fn list_recent_unread_conversations(
        &self,
        request: Request<ListRecentUnreadConversationsRequest>,
    ) -> Result<Response<ListRecentUnreadConversationsResponse>, Status> {
        let ctx = require_ctx_from_request(&request)?;
        require_service_caller(&ctx)?;
        let conversations = self
            .query_handler
            .handle_list_recent_unread_conversations(&ctx, request.into_inner().into())
            .await
            .into_grpc()?;
        Ok(Response::new(ListRecentUnreadConversationsResponse {
            conversations: conversations.into_iter().map(Into::into).collect(),
        }))
    }

    async fn batch_get_user_notification_settings(
        &self,
        request: Request<BatchGetUserNotificationSettingsRequest>,
    ) -> Result<Response<BatchGetUserNotificationSettingsResponse>, Status> {
        let ctx = require_ctx_from_request(&request)?;
        require_service_caller(&ctx)?;
        let entries = self
            .query_handler
            .handle_batch_get_user_notification_settings(&ctx, request.into_inner().into())
            .await
            .into_grpc()?;
        Ok(Response::new(BatchGetUserNotificationSettingsResponse {
            settings: entries
                .into_iter()
                .map(|(user_id, settings)| (user_id, settings.into()))
                .collect(),
        }))
    }

    async fn list_notification_subscribers(
        &self,
        request: Request<ListNotificationSubscribersRequest>,
    ) -> Result<Response<ListNotificationSubscribersResponse>, Status> {
        let ctx = require_ctx_from_request(&request)?;
        require_service_caller(&ctx)?;
        let page = self
            .query_handler
            .handle_list_notification_subscribers(&ctx, request.into_inner().into())
            .await
            .into_grpc()?;
        Ok(Response::new(page.into()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flare_im_server_runtime::context::ActorContext;

    fn actor(actor_type: ActorType) -> Context {
        Context::with_request_id("req-internal-read")
            .with_app_id("app-a")
            .with_actor(ActorContext::new("caller").with_type(actor_type))
    }

    /// 按用户读只对服务开放：用户（哪怕读的是自己）、管理员、系统身份、没有身份的调用都拒绝。
    #[test]
    fn only_a_service_actor_may_read_on_behalf_of_a_user() {
        assert!(require_service_caller(&actor(ActorType::Service)).is_ok());
        for other in [ActorType::User, ActorType::AppAdmin, ActorType::System] {
            assert_eq!(
                require_service_caller(&actor(other)).unwrap_err().code(),
                tonic::Code::PermissionDenied
            );
        }
        let anonymous = Context::with_request_id("req-internal-read")
            .with_app_id("app-a")
            .with_user_id("alice");
        assert_eq!(
            require_service_caller(&anonymous).unwrap_err().code(),
            tonic::Code::PermissionDenied
        );
    }
}
