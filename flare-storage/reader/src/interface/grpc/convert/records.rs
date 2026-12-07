//! 按消息 ID 的附属记录（编辑历史、已读、标记、反应、事件链）。

use flare_im_core_contracts::timestamp::datetime_to_timestamp;
use flare_im_core_protocol_grpc::storage::{
    MessageEditHistoryEntry, MessageMarkEntry, MessageReactionItem, MessageReadListEntry,
    QueryMessageEventsRequest,
};
use flare_im_core_protocol_grpc_types::common::{MessageContent, Pagination};
use prost::Message as _;
use tonic::Status;

use crate::application::queries::{MessageRecordsQuery, OffsetPage, QueryMessageEventsQuery};
use crate::domain::aggregate::{
    EditHistoryEntry, EventType, MarkEntry, ReactionItem, ReadListEntry,
};

/// 编辑历史、已读、标记共用的入参：`message_id` 必填，分页取 `limit` 与偏移游标。
pub(crate) fn message_records_query(
    message_id: String,
    pagination: Option<&Pagination>,
) -> Result<MessageRecordsQuery, Status> {
    if message_id.trim().is_empty() {
        return Err(Status::invalid_argument("message_id is required"));
    }
    Ok(MessageRecordsQuery::new(
        message_id,
        pagination.map(|pagination| pagination.limit),
        pagination.map(|pagination| pagination.cursor.as_str()),
    ))
}

/// 偏移分页的回包：`previous_cursor` 是本页的起始偏移。
pub(crate) fn offset_pagination<T>(
    page: &OffsetPage<T>,
    query: &MessageRecordsQuery,
) -> Pagination {
    Pagination {
        cursor: page.next_cursor.clone(),
        limit: query.limit,
        has_more: page.has_more,
        previous_cursor: query.offset.to_string(),
        total_size: page.total_size,
    }
}

impl TryFrom<QueryMessageEventsRequest> for QueryMessageEventsQuery {
    type Error = Status;

    fn try_from(req: QueryMessageEventsRequest) -> Result<Self, Status> {
        let records = message_records_query(req.message_id, req.pagination.as_ref())?;
        let event_types = if req.event_types.is_empty() {
            None
        } else {
            let mut filter = Vec::with_capacity(req.event_types.len());
            for event_type in req.event_types {
                let converted = EventType::from_wire(event_type);
                if converted == EventType::Unspecified {
                    return Err(Status::invalid_argument(format!(
                        "unknown message event type: {event_type}"
                    )));
                }
                filter.push(converted);
            }
            Some(filter)
        };
        Ok(Self {
            records,
            event_types,
        })
    }
}

impl From<&EditHistoryEntry> for MessageEditHistoryEntry {
    fn from(e: &EditHistoryEntry) -> Self {
        Self {
            edit_version: e.edit_version,
            content: MessageContent::decode(e.content_bytes.as_slice()).ok(),
            edited_at: e.edited_at.map(datetime_to_timestamp),
            editor_id: e.editor_id.clone(),
            reason: e.reason.clone().unwrap_or_default(),
            show_edited_mark: e.show_edited_mark,
        }
    }
}

impl From<&ReadListEntry> for MessageReadListEntry {
    fn from(e: &ReadListEntry) -> Self {
        Self {
            user_id: e.user_id.clone(),
            read_at: e.read_at.map(datetime_to_timestamp),
            burned_at: e.burned_at.map(datetime_to_timestamp),
        }
    }
}

impl From<&MarkEntry> for MessageMarkEntry {
    fn from(e: &MarkEntry) -> Self {
        Self {
            user_id: e.user_id.clone(),
            mark_type: e.mark_type,
            color: e.color.as_deref().unwrap_or("").to_string(),
            marked_at: e.marked_at.map(datetime_to_timestamp),
        }
    }
}

impl From<&ReactionItem> for MessageReactionItem {
    fn from(r: &ReactionItem) -> Self {
        Self {
            emoji: r.emoji.clone(),
            user_ids: r.user_ids.clone(),
            count: r.count,
            last_updated: r.last_updated.map(datetime_to_timestamp),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn message_event_type_filter_rejects_unknown_values() {
        let status = QueryMessageEventsQuery::try_from(QueryMessageEventsRequest {
            message_id: "m1".into(),
            event_types: vec![999],
            ..Default::default()
        })
        .expect_err("unknown event type");
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn message_records_require_a_message_id() {
        let status = message_records_query(" ".into(), None).expect_err("blank id");
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
    }
}
