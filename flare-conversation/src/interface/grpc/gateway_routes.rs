use flare_im_core_protocol_grpc::conversation::{
    ListConversationParticipantsRequest, ListConversationParticipantsResponse,
    ListConversationsRequest, ListConversationsResponse, ListServiceParticipantsRequest,
    ListServiceParticipantsResponse, ListUserParticipantsRequest, ServiceParticipant,
    conversation_read_service_server::ConversationReadService,
    conversation_service_account_service_server::ConversationServiceAccountService,
    conversation_user_service_server::ConversationUserService,
};
use tonic::{Request, Response, Status};

use super::{ConversationGrpcHandler, convert::PARTICIPANT_MEMBERS_SCOPE_EXT_KEY};
use crate::application::handlers::ConversationAdapters;

#[tonic::async_trait]
impl<A: ConversationAdapters> ConversationUserService for ConversationGrpcHandler<A> {
    async fn list(
        &self,
        request: Request<ListConversationsRequest>,
    ) -> Result<Response<ListConversationsResponse>, Status> {
        self.list_conversations(request).await
    }

    async fn list_participants(
        &self,
        request: Request<ListUserParticipantsRequest>,
    ) -> Result<Response<ListConversationParticipantsResponse>, Status> {
        self.list_conversation_participants(
            request.map(|input| roster(input.conversation_id, input.cursor, input.limit)),
        )
        .await
    }
}

#[tonic::async_trait]
impl<A: ConversationAdapters> ConversationServiceAccountService for ConversationGrpcHandler<A> {
    async fn list_participants(
        &self,
        request: Request<ListServiceParticipantsRequest>,
    ) -> Result<Response<ListServiceParticipantsResponse>, Status> {
        let input = request.get_ref();
        if !(0..=100).contains(&input.limit)
            || input.cursor.len() > 512
            || input.cursor.trim() != input.cursor
            || input.cursor.chars().any(char::is_control)
            || input.conversation_id.is_empty()
            || input.conversation_id.len() > 128
            || !input.conversation_id.bytes().all(|byte| {
                byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'.' | b':' | b'@')
            })
        {
            return Err(Status::invalid_argument("invalid participant query"));
        }
        let response = self
            .list_conversation_participants(request.map(|input| {
                roster(
                    input.conversation_id,
                    input.cursor,
                    if input.limit > 0 { input.limit } else { 50 },
                )
            }))
            .await?
            .into_inner();
        Ok(Response::new(ListServiceParticipantsResponse {
            conversation_id: response.conversation_id,
            participants: response
                .participants
                .into_iter()
                .map(|participant| ServiceParticipant {
                    user_id: participant.user_id,
                    roles: participant.roles,
                })
                .collect(),
            next_cursor: response.next_cursor,
            has_more: response.has_more,
        }))
    }
}

fn roster(
    conversation_id: String,
    cursor: String,
    limit: i32,
) -> ListConversationParticipantsRequest {
    ListConversationParticipantsRequest {
        conversation_id,
        cursor,
        limit,
        ext: [(PARTICIPANT_MEMBERS_SCOPE_EXT_KEY.into(), "1".into())].into(),
        ..Default::default()
    }
}
