//! 会话序号分配端口：事件在准入后取一个会话 seq。

use flare_im_core_contracts::Ctx;
use flare_im_server_runtime::error::Result;

pub trait SequenceAllocatorPort: Send + Sync {
    async fn allocate_seq(&self, ctx: &Ctx, conversation_id: &str, tenant_id: &str) -> Result<u64>;
}
