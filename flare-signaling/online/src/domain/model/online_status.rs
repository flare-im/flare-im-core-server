use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OnlineStatusRecord {
    pub online: bool,
    pub server_id: String,
    pub gateway_id: Option<String>,
    pub cluster_id: Option<String>,
    pub last_seen: Option<DateTime<Utc>>,
    pub device_id: Option<String>,
    pub device_platform: Option<String>,
}

impl OnlineStatusRecord {
    /// 查不到会话的用户：离线，其余字段为空。
    pub fn offline() -> Self {
        Self {
            online: false,
            server_id: String::new(),
            gateway_id: None,
            cluster_id: None,
            last_seen: None,
            device_id: None,
            device_platform: None,
        }
    }
}
