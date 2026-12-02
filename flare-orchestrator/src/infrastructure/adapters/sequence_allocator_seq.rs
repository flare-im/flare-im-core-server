//! [`SequenceAllocatorPort`] 由共享的 `flare_im_core_seq::SequenceAllocator` 实现。

use flare_im_core_contracts::Ctx;
use flare_im_core_seq::SequenceAllocator;
use flare_im_server_runtime::error::Result;

use crate::domain::ports::SequenceAllocatorPort;

impl SequenceAllocatorPort for SequenceAllocator {
    async fn allocate_seq(&self, ctx: &Ctx, conversation_id: &str, tenant_id: &str) -> Result<u64> {
        SequenceAllocator::allocate_seq(self, ctx, conversation_id, tenant_id).await
    }
}
