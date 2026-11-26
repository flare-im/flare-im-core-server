//! 同步游标与已读位置命令。

/// 更新游标命令
#[derive(Debug, Clone)]
pub struct UpdateCursorCommand {
    pub conversation_id: String,
    pub sync_seq: i64,
}

/// 标记会话已读命令（read_seq 必须为明确的正数会话序列）
#[derive(Debug, Clone)]
pub struct MarkConversationAsReadCommand {
    pub conversation_id: String,
    pub read_seq: i64,
}
