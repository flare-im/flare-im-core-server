//! 热数据缓存仓储（Port）- 使用领域 Message，不依赖 proto

use std::future::Future;

use crate::domain::aggregate::Message;
use flare_im_core_contracts::Ctx;

pub trait HotCacheRepository: Send + Sync {
    fn store_hot(
        &self,
        ctx: &Ctx,
        message: &Message,
    ) -> impl Future<Output = flare_im_server_runtime::error::Result<()>> + Send;

    /// 批量存储消息；默认逐条 store_hot。
    fn store_hot_batch(
        &self,
        ctx: &Ctx,
        messages: &[Message],
    ) -> impl Future<Output = flare_im_server_runtime::error::Result<()>> + Send {
        async move {
            for message in messages {
                self.store_hot(ctx, message).await?;
            }
            Ok(())
        }
    }
}
