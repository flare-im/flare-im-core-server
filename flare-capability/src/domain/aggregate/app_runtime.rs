//! 管理员只读的应用运行时视图：本进程 `apps` 表里的一行（控制面投影或 init 预置行）。

use chrono::{DateTime, Utc};
use flare_im_core_contracts::domain::app::{AppQuota, AppStatus};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppRuntimeView {
    pub app_id: String,
    pub name: String,
    pub status: AppStatus,
    pub quota: AppQuota,
    /// `apps.config`（控制面透传的 settings_json）的 JSON 对象文本。
    pub settings_json: String,
    /// 本地持有的投影版本；`0` = 预置行，从未收到过投影。
    pub version: u64,
    pub projected_at: Option<DateTime<Utc>>,
    pub updated_at: Option<DateTime<Utc>>,
}
