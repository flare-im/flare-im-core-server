//! 推送决策链的读模型（管理员排障）。

use flare_im_core_contracts::push_trace::PushTraceEntry;

/// 读出来的一条消息的决策链。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PushTraceRead {
    pub trace_key: String,
    /// 第一条记录的时刻：列最近的消息时取索引里的分数（记录被裁剪过也不变），
    /// 查一条消息时取最早的那条记录。
    pub first_at_ms: i64,
    /// 按时刻排好（几个服务各自批量写，写入顺序不一定是时间顺序）。
    pub entries: Vec<PushTraceEntry>,
}

impl PushTraceRead {
    /// 整条链的会话：第一条带会话的记录的 `conv`。
    pub fn conversation_id(&self) -> &str {
        self.entries
            .iter()
            .find_map(|entry| entry.conversation_id().filter(|id| !id.is_empty()))
            .unwrap_or_default()
    }
}

/// 读失败：推送 Redis 连不上、超时或回了错。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TraceReadUnavailable;

impl std::fmt::Display for TraceReadUnavailable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("push trace store unavailable")
    }
}

impl std::error::Error for TraceReadUnavailable {}
