//! `StorageReaderService`：消息、窗口、标签、附属记录、会话事件与会话头的读。

use flare_im_core_contracts::message::{message_into_proto, message_to_proto};
use flare_im_core_contracts::timestamp::datetime_to_timestamp;
use flare_im_core_protocol_grpc::storage::storage_reader_service_server::StorageReaderService;
use flare_im_core_protocol_grpc::storage::*;
use flare_im_server_runtime::auth::management::permission::MESSAGES_READ;
use tonic::{Request, Response, Status};
use tracing::error;

use super::{StorageRead, StorageReaderGrpcHandler, bound_read_user, storage_failure};
use crate::application::queries::{
    GetMessageQuery, ListMessageTagsQuery, QueryConversationEventsQuery, QueryMessagesBySeqQuery,
    QueryMessagesQuery,
};
use crate::domain::read_repo::MessageStorage;
use crate::interface::grpc::convert::records::{message_records_query, offset_pagination};

#[tonic::async_trait]
impl<M> StorageReaderService for StorageReaderGrpcHandler<M>
where
    M: MessageStorage + Send + Sync + Clone + 'static,
{
    async fn query_messages(
        &self,
        request: Request<QueryMessagesRequest>,
    ) -> Result<Response<QueryMessagesResponse>, Status> {
        let ctx = self.signed_read_ctx(&request)?;
        let req = request.into_inner();
        let query = QueryMessagesQuery {
            user_id: bound_read_user(&ctx, String::new())?,
            conversation_id: req.conversation_id,
            start_time: req.start_time,
            end_time: req.end_time,
            limit: req.limit,
            cursor: (!req.cursor.is_empty()).then(|| req.cursor.clone()),
            include_burned_placeholder: req.include_burned_placeholder,
        };
        let result = self
            .query_handler
            .handle_query_messages_with_pagination(&ctx, query)
            .await
            .map_err(|err| {
                error!(error = ?err, "Failed to query messages");
                storage_failure(&err, StorageRead::Listing)
            })?;
        Ok(Response::new(QueryMessagesResponse {
            messages: result.messages.iter().map(message_to_proto).collect(),
            next_cursor: result.next_cursor,
            has_more: result.has_more,
            pagination: Some(flare_im_core_protocol::common::Pagination {
                cursor: req.cursor,
                limit: req.limit,
                has_more: result.has_more,
                previous_cursor: String::new(),
                total_size: result.total_size,
            }),
        }))
    }

    async fn query_messages_by_seq(
        &self,
        request: Request<QueryMessagesBySeqRequest>,
    ) -> Result<Response<QueryMessagesBySeqResponse>, Status> {
        let ctx = self.signed_read_ctx(&request)?;
        let req = request.into_inner();
        let query = QueryMessagesBySeqQuery {
            user_id: bound_read_user(&ctx, req.user_id)?,
            conversation_id: req.conversation_id,
            after_seq: req.after_seq,
            before_seq: (req.before_seq != 0).then_some(req.before_seq),
            limit: req.limit,
            include_burned_placeholder: req.include_burned_placeholder,
        };
        let page = self
            .query_handler
            .handle_query_messages_by_seq(&ctx, query)
            .await
            .map_err(|err| {
                error!(error = ?err, "Failed to query messages by seq");
                storage_failure(&err, StorageRead::Listing)
            })?;
        Ok(Response::new(QueryMessagesBySeqResponse {
            messages: page.messages.into_iter().map(message_into_proto).collect(),
            next_cursor: page.next_cursor,
            has_more: page.has_more,
            last_seq: page.last_seq,
        }))
    }

    async fn query_conversations_message_windows(
        &self,
        request: Request<QueryConversationsMessageWindowsRequest>,
    ) -> Result<Response<QueryConversationsMessageWindowsResponse>, Status> {
        let ctx = self.signed_read_ctx(&request)?;
        let req = request.into_inner();
        let user_id = bound_read_user(&ctx, req.user_id)?;
        let targets: Vec<(String, i64)> = req
            .targets
            .into_iter()
            .map(|t| (t.conversation_id, t.after_seq))
            .collect();
        let windows = self
            .query_handler
            .handle_query_conversations_message_windows(
                &ctx,
                &targets,
                user_id.as_deref(),
                req.per_conversation_limit,
                req.newest_window,
                req.include_burned_placeholder,
            )
            .await
            .map_err(|err| {
                error!(error = ?err, "Failed to query conversations message windows");
                storage_failure(&err, StorageRead::Listing)
            })?;
        Ok(Response::new(QueryConversationsMessageWindowsResponse {
            windows: windows
                .into_iter()
                .map(|window| ConversationMessageWindow {
                    conversation_id: window.conversation_id,
                    // 按值转换：move 内容字节/字符串，整页免深拷贝。
                    messages: window
                        .messages
                        .into_iter()
                        .map(message_into_proto)
                        .collect(),
                    last_seq: window.last_seq,
                })
                .collect(),
        }))
    }

    async fn get_message(
        &self,
        request: Request<GetMessageRequest>,
    ) -> Result<Response<GetMessageResponse>, Status> {
        let ctx = match self.message_operation_ctx(&request)? {
            Some(ctx) => ctx,
            None => self.admin_ctx(&request, MESSAGES_READ)?,
        };
        let query = GetMessageQuery {
            message_id: request.into_inner().message_id,
        };
        let message = self
            .query_handler
            .handle_get_message(&ctx, query)
            .await
            .map_err(|err| {
                error!(error = ?err, "Failed to get message");
                storage_failure(&err, StorageRead::Lookup)
            })?;
        Ok(Response::new(GetMessageResponse {
            message: message.as_ref().map(message_to_proto),
        }))
    }

    async fn list_message_tags(
        &self,
        request: Request<ListMessageTagsRequest>,
    ) -> Result<Response<ListMessageTagsResponse>, Status> {
        let ctx = self.signed_read_ctx(&request)?;
        let tags = self
            .query_handler
            .handle_list_message_tags(&ctx, ListMessageTagsQuery {})
            .await
            // 以前读失败时回空列表，调用方分不清「没有标签」与「存储故障」。
            .map_err(|err| {
                error!(error = ?err, "Failed to list message tags");
                storage_failure(&err, StorageRead::Listing)
            })?;
        Ok(Response::new(ListMessageTagsResponse { tags }))
    }

    async fn query_message_edit_history(
        &self,
        request: Request<QueryMessageEditHistoryRequest>,
    ) -> Result<Response<QueryMessageEditHistoryResponse>, Status> {
        let ctx = self.signed_read_ctx(&request)?;
        let req = request.into_inner();
        let query = message_records_query(req.message_id, req.pagination.as_ref())?;
        let page = self
            .query_handler
            .handle_query_message_edit_history(&ctx, query.clone())
            .await
            .map_err(|err| {
                error!(error = ?err, message_id = %query.message_id, "query_message_edit_history failed");
                storage_failure(&err, StorageRead::Lookup)
            })?;
        Ok(Response::new(QueryMessageEditHistoryResponse {
            pagination: Some(offset_pagination(&page, &query)),
            edit_history: page.items.iter().map(Into::into).collect(),
        }))
    }

    async fn query_message_read_list(
        &self,
        request: Request<QueryMessageReadListRequest>,
    ) -> Result<Response<QueryMessageReadListResponse>, Status> {
        let ctx = self.signed_read_ctx(&request)?;
        let req = request.into_inner();
        let query = message_records_query(req.message_id, req.pagination.as_ref())?;
        let page = self
            .query_handler
            .handle_query_message_read_list(&ctx, query.clone())
            .await
            .map_err(|err| {
                error!(error = ?err, message_id = %query.message_id, "query_message_read_list failed");
                storage_failure(&err, StorageRead::Lookup)
            })?;
        Ok(Response::new(QueryMessageReadListResponse {
            pagination: Some(offset_pagination(&page, &query)),
            read_list: page.items.iter().map(Into::into).collect(),
        }))
    }

    async fn query_message_marks(
        &self,
        request: Request<QueryMessageMarksRequest>,
    ) -> Result<Response<QueryMessageMarksResponse>, Status> {
        let ctx = self.signed_read_ctx(&request)?;
        let req = request.into_inner();
        let query = message_records_query(req.message_id, req.pagination.as_ref())?;
        let page = self
            .query_handler
            .handle_query_message_marks(&ctx, query.clone())
            .await
            .map_err(|err| {
                error!(error = ?err, message_id = %query.message_id, "query_message_marks failed");
                storage_failure(&err, StorageRead::Lookup)
            })?;
        Ok(Response::new(QueryMessageMarksResponse {
            pagination: Some(offset_pagination(&page, &query)),
            marks: page.items.iter().map(Into::into).collect(),
        }))
    }

    async fn query_message_reactions(
        &self,
        request: Request<QueryMessageReactionsRequest>,
    ) -> Result<Response<QueryMessageReactionsResponse>, Status> {
        let ctx = self.signed_read_ctx(&request)?;
        let req = request.into_inner();
        if req.message_id.trim().is_empty() {
            return Err(Status::invalid_argument("message_id is required"));
        }
        let reactions = self
            .query_handler
            .handle_query_message_reactions(&ctx, &req.message_id)
            .await
            .map_err(|err| {
                error!(error = ?err, message_id = %req.message_id, "query_message_reactions failed");
                storage_failure(&err, StorageRead::Lookup)
            })?;
        Ok(Response::new(QueryMessageReactionsResponse {
            reactions: reactions.iter().map(Into::into).collect(),
            pagination: req.pagination,
        }))
    }

    async fn query_conversation_events(
        &self,
        request: Request<QueryConversationEventsRequest>,
    ) -> Result<Response<QueryConversationEventsResponse>, Status> {
        let ctx = self.signed_read_ctx(&request)?;
        let req = request.into_inner();
        if req.conversation_id.trim().is_empty() {
            return Err(Status::invalid_argument("conversation_id is required"));
        }
        let query = QueryConversationEventsQuery {
            conversation_id: req.conversation_id,
            after_seq: req.after_seq,
            before_seq: req.before_seq,
            limit: req.limit,
            event_type_filter: req.event_type_filter,
        };
        let page = self
            .query_handler
            .query_conversation_events_page(&ctx, query)
            .await
            .map_err(|err| {
                error!(error = ?err, "query_conversation_events failed");
                storage_failure(&err, StorageRead::Listing)
            })?;
        Ok(Response::new(QueryConversationEventsResponse {
            events: page.events,
            last_seq: page.last_seq,
            has_more: page.has_more,
            next_cursor: page.next_cursor,
        }))
    }

    async fn get_conversation_message_head(
        &self,
        request: Request<GetConversationMessageHeadRequest>,
    ) -> Result<Response<GetConversationMessageHeadResponse>, Status> {
        let ctx = self.head_read_ctx(&request)?;
        let req = request.into_inner();
        if req.conversation_id.trim().is_empty() {
            return Err(Status::invalid_argument("conversation_id is required"));
        }
        let head = self
            .query_handler
            .get_conversation_message_head_grpc(&ctx, &req.conversation_id)
            .await
            .map_err(|err| {
                error!(error = ?err, "get_conversation_message_head failed");
                storage_failure(&err, StorageRead::Listing)
            })?;
        Ok(Response::new(match head {
            Some(head) => GetConversationMessageHeadResponse {
                max_seq: head.max_seq,
                last_message_id: head.last_message_id,
                last_timestamp: head.last_at.map(datetime_to_timestamp),
            },
            None => GetConversationMessageHeadResponse {
                max_seq: 0,
                last_message_id: String::new(),
                last_timestamp: None,
            },
        }))
    }
}
