//! 群聊已读回执查询：已读摘要、已读 / 未读成员。

/// 群聊里调用者自己发送的一批消息的已读摘要。
#[derive(Debug, Clone)]
pub struct GetMessageReadSummariesQuery {
    pub conversation_id: String,
    /// `1..=MAX_READ_SUMMARY_MESSAGES` 个互不相同的服务端消息 ID。
    pub server_msg_ids: Vec<String>,
}

/// 群聊里调用者自己发送的一条消息的已读或未读成员（分页）。
#[derive(Debug, Clone)]
pub struct ListMessageReadersQuery {
    pub conversation_id: String,
    pub server_msg_id: String,
    pub state: crate::domain::model::ReaderState,
    pub cursor: String,
    /// 0 取默认页大小；上限 `MAX_READER_PAGE`。
    pub limit: i32,
}
