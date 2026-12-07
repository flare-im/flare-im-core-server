//! `ConversationReadService`：Bootstrap / 列表 / 详情（只读原子能力）

use flare_im_core_protocol_grpc::conversation::conversation_read_service_server::ConversationReadService;
use flare_im_core_protocol_grpc::conversation::{
    ConversationBootstrapRequest, ConversationBootstrapResponse, GetConversationDetailRequest,
    GetConversationDetailResponse, ListConversationParticipantsRequest,
    ListConversationParticipantsResponse, ListConversationsRequest, ListConversationsResponse,
};
use flare_im_server_runtime::error::grpc::IntoGrpc;
use flare_im_server_runtime::require_ctx_from_request;
use tonic::{Request, Response, Status};

use super::ConversationGrpcHandler;
use super::convert::ParticipantRead;
use super::service_readers::{ReadKind, admit_service_reader};
use crate::application::handlers::ConversationAdapters;

#[tonic::async_trait]
impl<A: ConversationAdapters> ConversationReadService for ConversationGrpcHandler<A> {
    async fn conversation_bootstrap(
        &self,
        request: Request<ConversationBootstrapRequest>,
    ) -> Result<Response<ConversationBootstrapResponse>, Status> {
        let ctx = require_ctx_from_request(&request)?;
        admit_service_reader(&ctx, &self.trusted_integrations, ReadKind::Other)?;
        let bootstrap = self
            .query_handler
            .handle_conversation_bootstrap(&ctx, request.into_inner().into())
            .await
            .into_grpc()?;
        Ok(Response::new(ConversationBootstrapResponse {
            conversations: bootstrap.summaries.into_iter().map(Into::into).collect(),
            recent_messages: bootstrap.recent_messages,
            devices: bootstrap.devices.into_iter().map(Into::into).collect(),
            server_cursor_map: bootstrap.cursor_map,
            policy: Some(bootstrap.policy.into()),
        }))
    }

    async fn list_conversations(
        &self,
        request: Request<ListConversationsRequest>,
    ) -> Result<Response<ListConversationsResponse>, Status> {
        let ctx = require_ctx_from_request(&request)?;
        admit_service_reader(&ctx, &self.trusted_integrations, ReadKind::Other)?;
        let (summaries, next_cursor, has_more) = self
            .query_handler
            .handle_list_conversations(&ctx, request.into_inner().into())
            .await
            .into_grpc()?;
        Ok(Response::new(ListConversationsResponse {
            conversations: summaries.into_iter().map(Into::into).collect(),
            next_cursor: next_cursor.unwrap_or_default(),
            has_more,
        }))
    }

    async fn get_conversation_detail(
        &self,
        request: Request<GetConversationDetailRequest>,
    ) -> Result<Response<GetConversationDetailResponse>, Status> {
        let ctx = require_ctx_from_request(&request)?;
        admit_service_reader(&ctx, &self.trusted_integrations, ReadKind::Other)?;
        let conv = self
            .query_handler
            .handle_get_conversation_detail(&ctx, request.into_inner().into())
            .await
            .into_grpc()?;
        Ok(Response::new(GetConversationDetailResponse {
            detail: Some(conv.into()),
            ..Default::default()
        }))
    }

    async fn list_conversation_participants(
        &self,
        request: Request<ListConversationParticipantsRequest>,
    ) -> Result<Response<ListConversationParticipantsResponse>, Status> {
        let ctx = require_ctx_from_request(&request)?;
        admit_service_reader(&ctx, &self.trusted_integrations, ReadKind::Participants)?;
        match ParticipantRead::from(request.into_inner()) {
            ParticipantRead::Members(query) => {
                let conversation_id = query.conversation_id.trim().to_string();
                let participants = self
                    .query_handler
                    .handle_find_conversation_members(&ctx, query)
                    .await
                    .into_grpc()?;
                Ok(Response::new(ListConversationParticipantsResponse {
                    conversation_id,
                    participants: participants.into_iter().map(Into::into).collect(),
                    ..Default::default()
                }))
            }
            ParticipantRead::Page(query) => {
                let page = self
                    .query_handler
                    .handle_list_conversation_participants(&ctx, query)
                    .await
                    .into_grpc()?;
                Ok(Response::new(ListConversationParticipantsResponse {
                    conversation_id: page.conversation_id,
                    participants: page.participants.into_iter().map(Into::into).collect(),
                    next_cursor: page.next_cursor.unwrap_or_default(),
                    has_more: page.has_more,
                    participant_version: page.participant_version,
                    member_count: page.member_count,
                    ext: Default::default(),
                }))
            }
        }
    }
}
