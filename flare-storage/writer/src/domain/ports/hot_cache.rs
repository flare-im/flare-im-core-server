//! 热数据缓存仓储（Port）- 使用领域 Message，不依赖 proto

use crate::domain::aggregate::Message;
use flare_im_core_contracts::Ctx;

pub trait HotCacheRepository: Send + Sync {
    async fn store_hot(
        &self,
        ctx: &Ctx,
        message: &Message,
    ) -> flare_im_server_runtime::error::Result<()>;

    /// 批量存储消息；默认逐条 store_hot。
    async fn store_hot_batch(
        &self,
        ctx: &Ctx,
        messages: &[Message],
    ) -> flare_im_server_runtime::error::Result<()> {
        for message in messages {
            self.store_hot(ctx, message).await?;
        }
        Ok(())
    }
}
