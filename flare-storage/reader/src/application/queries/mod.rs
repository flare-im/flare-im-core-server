//! 查询结构体定义（Query DTO）

/// 查询消息列表
#[derive(Debug, Clone)]
pub struct QueryMessagesQuery {
    /// 按谁的可见性读：签名上下文里的用户。有值时套用他的可见下限（入群前、清空记录前的
    /// 消息不返回）和按用户隐藏；`None` 是服务视角的共享读。
    pub user_id: Option<String>,
    pub conversation_id: String,
    pub start_time: i64,
    pub end_time: i64,
    pub limit: i32,
    pub cursor: Option<String>,
    pub include_burned_placeholder: bool,
}

/// 获取单条消息
#[derive(Debug, Clone)]
pub struct GetMessageQuery {
    pub message_id: String,
}

/// 搜索消息
#[derive(Debug, Clone)]
pub struct SearchMessagesQuery {
    pub filters: Vec<crate::domain::aggregate::FilterExpression>,
    pub start_time: i64, // 改为 i64，与 QueryMessagesQuery 保持一致
    pub end_time: i64,
    pub limit: i32,
}

/// 列出所有标签
#[derive(Debug, Clone)]
pub struct ListMessageTagsQuery {
    // 无参数
}

/// 基于 seq 查询消息列表
#[derive(Debug, Clone)]
pub struct QueryMessagesBySeqQuery {
    pub conversation_id: String,
    pub after_seq: i64,
    pub before_seq: Option<i64>,
    pub limit: i32,
    pub user_id: Option<String>,
    pub include_burned_placeholder: bool,
}

/// 会话事件分页（`QueryConversationEvents`）：`limit` 由处理器钳到 1..=500
#[derive(Debug, Clone)]
pub struct QueryConversationEventsQuery {
    pub conversation_id: String,
    pub after_seq: i64,
    pub before_seq: i64,
    pub limit: i32,
    pub event_type_filter: Vec<i32>,
}

/// 一条消息的附属记录（编辑历史、已读、标记）或事件链：按偏移分页，`limit` 钳到 1..=500
/// （没给是 100），游标是上一页给出的偏移（解不开按 0）。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MessageRecordsQuery {
    pub message_id: String,
    pub limit: i32,
    pub offset: i64,
}

impl MessageRecordsQuery {
    pub fn new(message_id: String, limit: Option<i32>, cursor: Option<&str>) -> Self {
        Self {
            message_id,
            limit: limit.unwrap_or(100).clamp(1, 500),
            offset: cursor
                .and_then(|cursor| cursor.trim().parse::<i64>().ok())
                .unwrap_or_default()
                .max(0),
        }
    }
}

/// 按消息拉事件链（管理检索）：`event_types` 为空不过滤。
#[derive(Debug, Clone)]
pub struct QueryMessageEventsQuery {
    pub records: MessageRecordsQuery,
    pub event_types: Option<Vec<crate::domain::aggregate::EventType>>,
}

/// 按偏移分好的一页：`next_cursor` 是下一页的偏移，没有下一页时为空。
#[derive(Debug, Clone)]
pub struct OffsetPage<T> {
    pub items: Vec<T>,
    pub has_more: bool,
    pub next_cursor: String,
    /// 全量条数；后端不报总数时为 0。
    pub total_size: i64,
}

/// 按 seq 读出的一页消息。
#[derive(Debug, Clone)]
pub struct SeqMessagesPage {
    pub messages: Vec<flare_im_core_contracts::message::Message>,
    pub has_more: bool,
    pub last_seq: i64,
    /// `seq:<seq>:<server_id>`，取自本页最后一条。
    pub next_cursor: String,
}

/// 一个会话的最新消息窗口。
#[derive(Debug, Clone)]
pub struct MessageWindow {
    pub conversation_id: String,
    pub messages: Vec<flare_im_core_contracts::message::Message>,
    pub last_seq: i64,
}

/// 会话事件的一页（线上形状是 Core 共享内核的事件记录）。
#[derive(Debug, Clone)]
pub struct ConversationEventsPage {
    pub events: Vec<flare_im_core_protocol::common::Event>,
    pub last_seq: i64,
    pub has_more: bool,
    pub next_cursor: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn message_record_pagination_is_bounded_and_cursor_is_offset() {
        let query = MessageRecordsQuery::new("m1".into(), Some(5_000), Some("40"));
        assert_eq!((query.limit, query.offset), (500, 40));
        let query = MessageRecordsQuery::new("m1".into(), None, Some("-3"));
        assert_eq!((query.limit, query.offset), (100, 0));
    }
}
