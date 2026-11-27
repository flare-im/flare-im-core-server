//! DATA 通道上行端口（Command 侧）

use async_trait::async_trait;
use flare_im_core_contracts::Ctx;
use flare_im_server_runtime::error::Result;

#[async_trait]
pub trait IDataCommandPort: Send + Sync {
    /// 把已编码的业务自定义数据转给路由；返回回给发起连接的 DATA 载荷（已编码），没有应答时为 `None`。
    async fn send_data(&self, tx: &Ctx, data: Vec<u8>) -> Result<Option<Vec<u8>>>;
}
