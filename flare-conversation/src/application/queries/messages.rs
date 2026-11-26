//! 消息同步查询。

/// 同步消息查询
#[derive(Debug, Clone)]
pub struct SyncMessagesQuery {
    pub conversation_id: String,
    pub since_ts: i64,
    pub cursor: Option<String>,
    pub limit: i32,
}
