//! 发送幂等账本（PG `message_idempotency_ledger`）的只读端口。
//!
//! Redis 去重（[`crate::domain::ports::IngestIdempotencyStore`]）只覆盖结果 TTL 这么长的窗口。客户端离线超过这个窗口后
//! 用同一 `client_msg_id` 重发，或 Redis 丢了去重键，摄入会把它当新消息处理。账本由 Storage Writer 在落库
//! 的同一事务里写入，按 `(tenant_id, sender_id, conversation_id, client_msg_id)` 唯一，保留 7 天。发送前由
//! [`crate::domain::aggregate::LedgerLookbackPolicy`] 决定是否回查历史发送。发送后以同一身份核对消息行，确认 Persisted。

use crate::domain::aggregate::SendAckDurability;
use async_trait::async_trait;
use flare_im_server_runtime::error::Result;

/// 账本里一次发送的结果。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LedgerRecord {
    /// 入账消息所在会话：重发不会换会话，会话不同说明 `client_msg_id` 被复用，不能回放。
    pub conversation_id: String,
    pub server_id: String,
    pub conversation_seq: u64,
    pub durability: SendAckDurability,
}

#[async_trait]
pub trait IdempotencyLedger: Send + Sync {
    /// 按会话内发送身份读入账结果；没有入账返回 `None`。
    async fn find(
        &self,
        tenant_id: &str,
        sender_id: &str,
        conversation_id: &str,
        client_msg_id: &str,
    ) -> Result<Option<LedgerRecord>>;

    /// Read the canonical receipt only while its matching archive row is queryable.
    async fn find_committed(
        &self,
        tenant_id: &str,
        sender_id: &str,
        conversation_id: &str,
        client_msg_id: &str,
    ) -> Result<Option<(String, u64)>>;
}
