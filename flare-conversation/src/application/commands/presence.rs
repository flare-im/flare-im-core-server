//! 设备在线状态命令。

use crate::domain::model::{ConflictResolutionPolicy, DeviceState};

/// 更新设备状态命令
#[derive(Debug, Clone)]
pub struct UpdatePresenceCommand {
    pub device_id: String,
    pub device_platform: Option<String>,
    pub state: DeviceState,
    pub conflict_resolution: Option<ConflictResolutionPolicy>,
    pub notify_conflict: bool,
    pub conflict_reason: Option<String>,
}
