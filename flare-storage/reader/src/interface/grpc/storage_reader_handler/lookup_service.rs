//! `StorageMessageLookupService`：消息操作检查按 ID 批量定位消息。

use flare_im_core_protocol_grpc::storage::storage_message_lookup_service_server::StorageMessageLookupService;
use flare_im_core_protocol_grpc::storage::{
    LocateMessagesRequest, LocateMessagesResponse, LocatedMessage,
};
use tonic::{Request, Response, Status};
use tracing::error;

use super::{StorageRead, StorageReaderGrpcHandler, storage_failure};
use crate::domain::read_repo::MessageStorage;

/// The most ids one `LocateMessages` call may name: a read receipt's visible page.
pub const MAX_LOCATED_MESSAGES: usize = 50;
/// The longest server message id a lookup accepts.
pub(super) const MAX_LOCATED_MESSAGE_ID_BYTES: usize = 128;

/// 1..=[`MAX_LOCATED_MESSAGES`] distinct, non-blank ids of at most
/// [`MAX_LOCATED_MESSAGE_ID_BYTES`].
pub(super) fn valid_located_ids(ids: &[String]) -> bool {
    let mut distinct = std::collections::HashSet::with_capacity(ids.len());
    !ids.is_empty()
        && ids.len() <= MAX_LOCATED_MESSAGES
        && ids.iter().all(|id| {
            !id.trim().is_empty()
                && id.len() <= MAX_LOCATED_MESSAGE_ID_BYTES
                && distinct.insert(id.as_str())
        })
}

#[tonic::async_trait]
impl<M> StorageMessageLookupService for StorageReaderGrpcHandler<M>
where
    M: MessageStorage + Send + Sync + Clone + 'static,
{
    /// Where a batch of messages is, for an operation check made as the Orchestrator itself (the
    /// same identity `GetMessage` admits for one, see [`super::MESSAGE_OPERATION_READERS`]): one index
    /// lookup for the whole batch, no content. Every other caller is refused.
    async fn locate_messages(
        &self,
        request: Request<LocateMessagesRequest>,
    ) -> Result<Response<LocateMessagesResponse>, Status> {
        let ctx = self.message_operation_ctx(&request)?.ok_or_else(|| {
            Status::permission_denied("message lookups are for message operation checks only")
        })?;
        let ids = request.into_inner().server_msg_ids;
        if !valid_located_ids(&ids) {
            return Err(Status::invalid_argument(format!(
                "1..={MAX_LOCATED_MESSAGES} distinct server_msg_ids are required"
            )));
        }
        match self.query_handler.handle_locate_messages(&ctx, &ids).await {
            Ok(located) => Ok(Response::new(LocateMessagesResponse {
                messages: located
                    .into_iter()
                    .map(|(server_msg_id, conversation_id)| LocatedMessage {
                        server_msg_id,
                        conversation_id,
                    })
                    .collect(),
            })),
            Err(err) => {
                error!(error = ?err, ids = ids.len(), "locate_messages failed");
                // No "not found" here: ids not stored are simply absent.
                Err(storage_failure(&err, StorageRead::Listing))
            }
        }
    }
}
