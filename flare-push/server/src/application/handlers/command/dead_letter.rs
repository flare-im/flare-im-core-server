//! 死信用例：消费端处理不了的原始记录写进推送 DLQ。写成功之后来源记录才能确认。

use std::sync::Arc;

use flare_im_core_contracts::Ctx;
use flare_im_server_runtime::error::Result;

use crate::domain::ports::PushDeadLetterPort;

pub struct DeadLetterHandler {
    dlq: Arc<dyn PushDeadLetterPort>,
}

impl DeadLetterHandler {
    pub fn new(dlq: Arc<dyn PushDeadLetterPort>) -> Self {
        Self { dlq }
    }

    /// `key` 是 DLQ 分区键：信封可解码时用会话 ID，否则沿用原记录键。
    pub async fn dead_letter(&self, ctx: &Ctx, key: Option<&str>, payload: Vec<u8>) -> Result<()> {
        self.dlq.publish_dlq(ctx, key, payload).await
    }
}
