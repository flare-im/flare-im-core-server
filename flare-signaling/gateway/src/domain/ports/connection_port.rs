//! 连接端口接口（领域层）
//!
//! 调 Signaling Online 的会话登记，读写本地传输连接表；网关基础设施实现见
//! [`crate::infrastructure::adapters::connection_port::ConnectionRepository`]。

use crate::domain::aggregate::{
    ConnectionInfo, DeviceStateReport, LoginVerdict, OnlineHeartbeat, OnlineLogin, OnlineLogout,
};
use async_trait::async_trait;
use flare_im_core_contracts::Ctx;
use flare_im_server_runtime::error::Result;
use std::collections::HashMap;
use std::time::Duration;

#[async_trait]
pub trait IConnectionPort: Send + Sync {
    async fn login(&self, ctx: &Ctx, login: OnlineLogin) -> Result<LoginVerdict>;
    async fn logout(&self, ctx: &Ctx, logout: OnlineLogout) -> Result<()>;
    async fn heartbeat(&self, ctx: &Ctx, heartbeat: OnlineHeartbeat) -> Result<()>;
    /// 把客户端上报的设备状态（前台 / 后台 / 托管中）转给 Online，按 Login 返回的会话 ID 定位；
    /// 会话已不存在时返回 `false`。
    async fn report_device_state(&self, ctx: &Ctx, report: DeviceStateReport) -> Result<bool>;
    async fn list_user_connections(
        &self,
        app_id: &str,
        user_id: &str,
    ) -> Result<Vec<ConnectionInfo>>;
    async fn get_connection_info(&self, connection_id: &str) -> Result<ConnectionInfo>;
    async fn get_connection_metadata(&self, connection_id: &str)
    -> Result<HashMap<String, String>>;

    /// 从本地连接态构建上行处理用 `Ctx`（应用/用户/设备等）
    async fn build_ctx(&self, connection_id: &str) -> Result<Ctx>;

    /// 设置这条连接自己的空闲期限；`None` 时按传输层的默认期限（`connection_timeout_secs`）回收。
    /// 连接不在时返回错误。
    async fn set_idle_timeout(&self, connection_id: &str, timeout: Option<Duration>) -> Result<()>;
}
