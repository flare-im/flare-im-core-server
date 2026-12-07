//! `MessageReadReceiptService`：群聊消息的已读摘要与已读名单（只读）。身份边界与
//! `ConversationReadService` 相同（见 [`super::signed_read_receipt_service`]）。

use flare_im_core_protocol_grpc::conversation::message_read_receipt_service_server::MessageReadReceiptService;
use flare_im_core_protocol_grpc::conversation::{
    GetMessageReadSummariesRequest, GetMessageReadSummariesResponse, ListMessageReadersRequest,
    ListMessageReadersResponse,
};
use flare_im_server_runtime::error::grpc::IntoGrpc;
use flare_im_server_runtime::require_ctx_from_request;
use tonic::{Request, Response, Status};

use super::ConversationGrpcHandler;
use crate::application::handlers::ConversationAdapters;
use crate::application::queries::{GetMessageReadSummariesQuery, ListMessageReadersQuery};
use crate::domain::MessageReadSummary;

#[tonic::async_trait]
impl<A: ConversationAdapters> MessageReadReceiptService for ConversationGrpcHandler<A> {
    async fn get_message_read_summaries(
        &self,
        request: Request<GetMessageReadSummariesRequest>,
    ) -> Result<Response<GetMessageReadSummariesResponse>, Status> {
        let ctx = require_ctx_from_request(&request)?;
        let query = GetMessageReadSummariesQuery::from(request.into_inner());
        let conversation_id = query.conversation_id.clone();
        let answer = self
            .query_handler
            .handle_get_message_read_summaries(&ctx, query)
            .await
            .into_grpc()?;
        Ok(Response::new(GetMessageReadSummariesResponse {
            conversation_id,
            available: answer.available,
            summaries: answer.summaries.into_iter().map(Into::into).collect(),
        }))
    }

    async fn list_message_readers(
        &self,
        request: Request<ListMessageReadersRequest>,
    ) -> Result<Response<ListMessageReadersResponse>, Status> {
        let ctx = require_ctx_from_request(&request)?;
        let query = ListMessageReadersQuery::try_from(request.into_inner())?;
        let conversation_id = query.conversation_id.clone();
        let server_msg_id = query.server_msg_id.clone();
        let page = self
            .query_handler
            .handle_list_message_readers(&ctx, query)
            .await
            .into_grpc()?;
        Ok(Response::new(ListMessageReadersResponse {
            summary: page.counts.map(|counts| {
                MessageReadSummary {
                    server_msg_id: server_msg_id.clone(),
                    counts,
                }
                .into()
            }),
            conversation_id,
            server_msg_id,
            available: page.available,
            user_ids: page.user_ids,
            next_cursor: page.next_cursor,
            has_more: page.has_more,
        }))
    }
}
