//! Hook 配置与执行证据的员工查询。范围由入口验过的 [`HookScopeGrant`] 决定。

use crate::domain::aggregate::{HookScopeGrant, StoredHookConfig};

/// 按数字 id 或 `hook_type:name`（调用方自己的范围里）读一条配置。
#[derive(Debug, Clone)]
pub struct GetHookConfig {
    pub grant: HookScopeGrant,
    pub hook_id: String,
}

/// 调用方自己范围里的配置。
#[derive(Debug, Clone)]
pub struct ListHookConfigs {
    pub grant: HookScopeGrant,
    pub hook_type: Option<String>,
    pub enabled_only: bool,
    /// 入口已限定在 1..=1000。
    pub limit: i32,
}

#[derive(Debug, Clone)]
pub struct HookConfigPage {
    pub configs: Vec<StoredHookConfig>,
    pub total: i64,
    pub has_more: bool,
}

/// 一条 Hook 的执行统计；时间为毫秒，缺省取最近 24 小时。
#[derive(Debug, Clone)]
pub struct GetHookStatistics {
    pub grant: HookScopeGrant,
    pub hook_id: String,
    pub start_ms: Option<i64>,
    pub end_ms: Option<i64>,
}

/// 一条 Hook 的执行记录，从新到旧；时间缺省取保留期上限内的全部。
#[derive(Debug, Clone)]
pub struct ListHookExecutions {
    pub grant: HookScopeGrant,
    pub hook_id: String,
    pub start_ms: Option<i64>,
    pub end_ms: Option<i64>,
    pub message_id: Option<String>,
    pub success_only: bool,
    /// 入口已限定在 1..=1000。
    pub limit: i32,
}
