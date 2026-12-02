//! 网关向 Online 登记、维持、注销会话时的领域形状；wire 转换在
//! `infrastructure::adapters::connection_port`。

use std::collections::HashMap;

use super::{DeviceLinkState, QualitySample};

/// 同一用户多设备登录时的冲突处理。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeviceConflict {
    Exclusive,
    PlatformExclusive,
    Coexist,
}

/// 一次建连登录。
#[derive(Debug, Clone)]
pub struct OnlineLogin {
    pub user_id: String,
    pub device_id: String,
    pub server_id: String,
    pub metadata: HashMap<String, String>,
    pub device_platform: String,
    pub app_version: String,
    pub conflict: DeviceConflict,
    pub device_state: DeviceLinkState,
}

/// Online 对登录的答复。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LoginVerdict {
    Registered { conversation_id: String },
    Refused { reason: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OnlineLogout {
    pub user_id: String,
    pub conversation_id: String,
}

#[derive(Debug, Clone)]
pub struct OnlineHeartbeat {
    pub user_id: String,
    pub conversation_id: String,
    pub quality: Option<QualitySample>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeviceStateReport {
    pub user_id: String,
    pub conversation_id: String,
    pub state: DeviceLinkState,
    pub badge: u32,
}
