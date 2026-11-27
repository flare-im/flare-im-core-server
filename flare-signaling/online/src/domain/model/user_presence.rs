use chrono::{DateTime, Utc};

use crate::domain::aggregate::Connection;

/// 用户在线状态：仍新鲜的会话，以及最近一次心跳的时刻。
#[derive(Debug, Clone)]
pub struct UserPresence {
    pub user_id: String,
    pub is_online: bool,
    pub devices: Vec<Connection>,
    pub last_seen: DateTime<Utc>,
}
