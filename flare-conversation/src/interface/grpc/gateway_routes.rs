use flare_grpc_proto::conversation::{
    ListConversationParticipantsRequest, ListConversationParticipantsResponse,
    ListConversationsRequest, ListConversationsResponse, ListServiceParticipantsRequest,
    ListUserParticipantsRequest, conversation_read_service_server::ConversationReadService,
    conversation_service_account_service_server::ConversationServiceAccountService,
    conversation_user_service_server::ConversationUserService,
};
use tonic::{Request, Response, Status};

use super::{ConversationGrpcHandler, read_service::PARTICIPANT_MEMBERS_SCOPE_EXT_KEY};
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
    ) -> Result<Response<ListConversationParticipantsResponse>, Status> {
        if !(0..=200).contains(&request.get_ref().limit) {
            return Err(Status::invalid_argument("invalid participant limit"));
        }
        self.list_conversation_participants(
            request.map(|input| roster(input.conversation_id, input.cursor, input.limit)),
        )
        .await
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
