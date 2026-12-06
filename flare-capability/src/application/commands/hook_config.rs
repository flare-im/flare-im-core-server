//! Hook 配置的员工命令：新建、补丁式更新、删除、启停与试调用。

use crate::domain::aggregate::{
    HookConfigItem, HookScopeGrant, HookSelectorConfig, HookTransportRequest,
};
use crate::domain::write_repo::hook_config::HookCommandKey;

/// 新建一条平台 Hook。
#[derive(Debug, Clone)]
pub struct CreateHookConfig {
    pub name: String,
    pub hook_type: String,
    pub order: i32,
    pub required: bool,
    /// 缺了在用例里报错（名称与类型先校验）。
    pub transport: Option<HookTransportRequest>,
    pub selector: Option<HookSelectorConfig>,
}

/// 补丁：`None` 的字段不改。
#[derive(Debug, Clone, Default)]
pub struct UpdateHookConfig {
    pub hook_id: String,
    pub name: Option<String>,
    pub order: Option<i32>,
    pub required: Option<bool>,
    pub transport: Option<HookTransportRequest>,
    pub selector: Option<HookSelectorConfig>,
}

#[derive(Debug, Clone)]
pub struct DeleteHookConfig {
    pub hook_id: String,
}

#[derive(Debug, Clone)]
pub struct SetHookStatus {
    pub hook_id: String,
    pub enabled: bool,
}

#[derive(Debug, Clone)]
pub enum HookConfigCommand {
    Create(CreateHookConfig),
    Update(UpdateHookConfig),
    Delete(DeleteHookConfig),
    SetStatus(SetHookStatus),
}

impl HookConfigCommand {
    /// 幂等记录与审计里的操作名。
    pub fn operation(&self) -> &'static str {
        match self {
            Self::Create(_) => "hooks.create",
            Self::Update(_) => "hooks.update",
            Self::Delete(_) => "hooks.delete",
            Self::SetStatus(_) => "hooks.set_status",
        }
    }
}

/// 一个员工命令的结果：入口把它编码成幂等回执，重放时原样返回。
#[derive(Debug, Clone)]
pub enum HookCommandOutcome {
    Saved {
        id: i64,
        /// 空串是平台。
        app_id: String,
        hook_type: String,
        item: Box<HookConfigItem>,
    },
    Deleted {
        hook_id: String,
        deleted: bool,
    },
    StatusSet {
        hook_id: String,
        enabled: bool,
        updated: bool,
    },
}

/// 入口验过的员工、幂等键与请求指纹。
#[derive(Debug, Clone)]
pub struct HookStaffCommand {
    pub grant: HookScopeGrant,
    pub actor_id: String,
    pub request_key: String,
    /// 有效请求（含审计原因）的 SHA-256。
    pub fingerprint: [u8; 32],
}

impl HookStaffCommand {
    pub(crate) fn key(&self, operation: &'static str) -> HookCommandKey {
        HookCommandKey {
            app_id: self.grant.app_id.clone(),
            actor_id: self.actor_id.clone(),
            operation,
            request_key: self.request_key.clone(),
        }
    }
}

/// 用样例载荷试调一个目标。有 `hook_id` 时用已存的目标，`transport` 按更新规则改它。
#[derive(Debug, Clone)]
pub struct ProbeHookTarget {
    pub grant: HookScopeGrant,
    pub hook_id: String,
    pub hook_type: String,
    pub transport: Option<HookTransportRequest>,
    pub request_id: String,
}
