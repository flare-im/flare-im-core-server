//! 登录用例的输入与结果

use crate::domain::value_object::{
    ConnectionQuality, DeviceAppState, DeviceAttention, DeviceConflictStrategy, DevicePriority,
    TokenVersion,
};

/// 网关替一条已鉴权的连接发起的登录。
#[derive(Debug, Clone, Default)]
pub struct LoginAttempt {
    pub user_id: String,
    pub device_id: String,
    pub device_platform: String,
    pub server_id: String,
    /// 客户端要的冲突策略；没带或本版本不认识时为空，登录据此拒绝。
    pub conflict_strategy: Option<DeviceConflictStrategy>,
    pub device_priority: DevicePriority,
    pub token_version: TokenVersion,
    pub initial_quality: Option<ConnectionQuality>,
    pub app_state: DeviceAppState,
    pub attention: DeviceAttention,
    /// 网关所在节点（跨地区路由）；没带时用本服务配置的默认值。
    pub gateway_id: Option<String>,
    pub identity_session_id: Option<String>,
    /// 网关这条物理连接的 ID；登录必须带。
    pub gateway_connection_id: Option<String>,
}

/// 登录成功后交回网关的结果。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoginOutcome {
    pub conversation_id: String,
    pub route_server: String,
    pub applied_strategy: DeviceConflictStrategy,
}
