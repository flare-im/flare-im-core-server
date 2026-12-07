//! 领域事件上行端口（Command 侧，非同步控制面）

use async_trait::async_trait;
use flare_im_core_contracts::Ctx;
use flare_im_core_protocol_grpc_types::common::Event;
use flare_im_server_runtime::error::Result;

#[async_trait]
pub trait IEventCommandPort: Send + Sync {
    async fn send_event(&self, tx: &Ctx, event: Event) -> Result<()>;
}
