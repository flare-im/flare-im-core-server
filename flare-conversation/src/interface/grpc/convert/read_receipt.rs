//! 群聊已读回执的 wire 转换：已读摘要与已读名单。

use flare_im_core_protocol_grpc::conversation::{
    GetMessageReadSummariesRequest, ListMessageReadersRequest,
    MessageReadSummary as ProtoMessageReadSummary, MessageReaderState,
};
use tonic::Status;

use crate::application::queries::{GetMessageReadSummariesQuery, ListMessageReadersQuery};
use crate::domain::{MessageReadSummary, ReaderState};

impl From<MessageReadSummary> for ProtoMessageReadSummary {
    fn from(summary: MessageReadSummary) -> Self {
        Self {
            server_msg_id: summary.server_msg_id,
            read_count: summary.counts.read_count,
            unread_count: summary.counts.unread_count,
            total: summary.counts.total,
        }
    }
}

impl From<GetMessageReadSummariesRequest> for GetMessageReadSummariesQuery {
    fn from(req: GetMessageReadSummariesRequest) -> Self {
        Self {
            conversation_id: req.conversation_id.trim().to_string(),
            server_msg_ids: req.server_msg_ids,
        }
    }
}

impl TryFrom<ListMessageReadersRequest> for ListMessageReadersQuery {
    type Error = Status;

    fn try_from(req: ListMessageReadersRequest) -> Result<Self, Status> {
        let state = match MessageReaderState::try_from(req.state) {
            Ok(MessageReaderState::Read) => ReaderState::Read,
            Ok(MessageReaderState::Unread) => ReaderState::Unread,
            _ => {
                return Err(Status::invalid_argument(
                    "state must be MESSAGE_READER_STATE_READ or MESSAGE_READER_STATE_UNREAD",
                ));
            }
        };
        Ok(Self {
            conversation_id: req.conversation_id.trim().to_string(),
            server_msg_id: req.server_msg_id.trim().to_string(),
            state,
            cursor: req.cursor,
            limit: req.limit,
        })
    }
}
