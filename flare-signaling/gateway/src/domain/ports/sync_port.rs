//! 同步出站端口：网关 **不解析** 同步请求，仅透传至下游（如 sync-orchestrator `ExecuteSync`）。

use async_trait::async_trait;
use flare_im_core_contracts::Ctx;

use crate::domain::aggregate::SyncForwarded;

#[async_trait]
pub trait ISyncPort: Send + std::marker::Sync {
    /// 原样转发已编码的同步请求，返回回给客户端的 DATA 载荷与写成的设置
    /// （业务成败在应答里，与 DATA 回包一致）。
    async fn forward_sync(
        &self,
        tx: &Ctx,
        body: Vec<u8>,
    ) -> flare_im_server_runtime::error::Result<SyncForwarded>;
}
