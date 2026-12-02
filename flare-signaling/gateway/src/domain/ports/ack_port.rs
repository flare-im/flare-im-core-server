//! 客户端 ACK 上报端口（Command 侧）
//!
//! 送达确认不在这里：它只在网关内消化，见
//! [`crate::application::handlers::SendAckDomainService::absorb_delivery_acks`]。

use async_trait::async_trait;
use flare_im_core_contracts::Ctx;
use flare_im_server_runtime::error::Result;

#[async_trait]
pub trait IAckReportPort: Send + Sync {
    /// 把已去掉送达确认的上行 ACK（已编码）上报路由。
    async fn report_ack(&self, tx: &Ctx, ack: Vec<u8>) -> Result<()>;
}
