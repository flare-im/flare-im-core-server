//! 在线状态的出站端口：信号发布、在线状态发布与监听。

use std::collections::HashMap;

use flare_im_server_runtime::error::Result;

use crate::domain::aggregate::OnlineStatusRecord;

/// 信号发布接口
pub trait SignalPublisher: Send + Sync {
    /// 发布信号到主题
    async fn publish_signal(
        &self,
        topic: &str,
        payload: &[u8],
        metadata: &HashMap<String, String>,
    ) -> Result<()>;
}

/// 在线状态发布接口
pub trait PresencePublisher: Send + Sync {
    /// 发布在线状态事件
    async fn publish_presence_event(
        &self,
        tenant_id: &str,
        event: PresenceChangeEvent,
    ) -> Result<()>;
    /// 发布用户状态事件
    async fn publish_user_presence_event(
        &self,
        tenant_id: &str,
        event: UserPresenceChange,
    ) -> Result<()>;
}

/// 在线状态监听接口
pub trait PresenceWatcher: Send + Sync {
    /// 监听用户在线状态变化
    async fn watch_presence(
        &self,
        tenant_id: &str,
        user_ids: &[String],
    ) -> Result<
        tokio::sync::mpsc::Receiver<flare_im_server_runtime::error::Result<PresenceChangeEvent>>,
    >;
}

/// 在线状态变化事件
#[derive(Debug, Clone)]
pub struct PresenceChangeEvent {
    pub user_id: String,
    pub status: OnlineStatusRecord,
    pub occurred_at: chrono::DateTime<chrono::Utc>,
    pub conflict_action: Option<i32>, // ConflictAction enum value
    pub reason: Option<String>,
}

/// 用户上线 / 下线的简报（只说在不在线，不带会话明细）。
#[derive(Debug, Clone)]
pub struct UserPresenceChange {
    pub user_id: String,
    pub is_online: bool,
    pub device_id: String,
    pub occurred_at: chrono::DateTime<chrono::Utc>,
}

