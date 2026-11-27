//! 连接端口接口（领域层）
//!
//! 请求/响应类型与 [`flare_grpc_proto::signaling`]（`online` 服务）一致；网关基础设施实现见
//! [`crate::infrastructure::adapters::connection_port::ConnectionRepository`]。

use crate::domain::model::ConnectionInfo;
use async_trait::async_trait;
use flare_grpc_proto::signaling::{
    GetOnlineStatusRequest, GetOnlineStatusResponse, HeartbeatRequest, HeartbeatResponse,
    LoginRequest, LoginResponse, LogoutRequest, LogoutResponse, ReportDeviceStateRequest,
    ReportDeviceStateResponse,
};
use flare_im_core_contracts::Ctx;
use flare_im_server_runtime::error::Result;
use std::collections::HashMap;

#[async_trait]
pub trait IConnectionPort: Send + Sync {
    async fn login(&self, ctx: &Ctx, request: LoginRequest) -> Result<LoginResponse>;
    async fn logout(&self, ctx: &Ctx, request: LogoutRequest) -> Result<LogoutResponse>;
    async fn heartbeat(&self, ctx: &Ctx, request: HeartbeatRequest) -> Result<HeartbeatResponse>;
    /// 把客户端上报的设备状态（前台 / 后台 / 托管中）转给 Online，按 Login 返回的会话 ID 定位。
    async fn report_device_state(
        &self,
        ctx: &Ctx,
        request: ReportDeviceStateRequest,
    ) -> Result<ReportDeviceStateResponse>;
    async fn get_online_status(
        &self,
        ctx: &Ctx,
        request: GetOnlineStatusRequest,
    ) -> Result<GetOnlineStatusResponse>;
    async fn list_user_connections(
        &self,
        tenant_id: &str,
        user_id: &str,
    ) -> Result<Vec<ConnectionInfo>>;
    async fn get_connection_info(&self, connection_id: &str) -> Result<ConnectionInfo>;
    async fn get_connection_metadata(&self, connection_id: &str)
    -> Result<HashMap<String, String>>;

    /// 从本地连接态构建上行处理用 `Ctx`（租户/用户/设备等）
    async fn build_ctx(&self, connection_id: &str) -> Result<Ctx>;
}
