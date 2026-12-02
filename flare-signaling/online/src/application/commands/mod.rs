//! 命令结构体定义（Command DTO）：入口层把 gRPC 请求转成这些命令，应用层不见线上类型。

use crate::domain::aggregate::LoginAttempt;
use crate::domain::aggregate::{ConnectionQuality, DeviceStateUpdate};

/// 登录命令
#[derive(Debug, Clone)]
pub struct LoginCommand {
    pub attempt: LoginAttempt,
}

/// 登出命令（也用于清扫器代替宕机网关注销连接）
#[derive(Debug, Clone)]
pub struct LogoutCommand {
    pub user_id: String,
    pub conversation_id: String,
}

/// 心跳命令
#[derive(Debug, Clone)]
pub struct HeartbeatCommand {
    pub user_id: String,
    pub conversation_id: String,
    /// 客户端带来的链路质量；没带或不合法时为空。
    pub quality: Option<ConnectionQuality>,
}

/// 设备状态上报命令
#[derive(Debug, Clone)]
pub struct ReportDeviceStateCommand {
    pub user_id: String,
    pub conversation_id: String,
    pub update: DeviceStateUpdate,
}
