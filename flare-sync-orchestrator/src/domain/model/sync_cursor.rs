//! 单设备在某会话上的同步游标（L1 游标缓存的领域形态）。

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SyncCursor {
    pub device_id: String,
    pub conversation_id: String,
    pub last_conversation_seq: u64,
    /// 最近一次同步时间，毫秒。
    pub last_sync_at: i64,
    pub last_read_seq: u64,
    pub last_message_seq: u64,
}
