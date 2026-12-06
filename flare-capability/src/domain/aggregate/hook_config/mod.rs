//! Hook 配置的控制面规则：调用方能动哪个范围、写入失败的种类、库里的一条配置与部署摘要，以及
//! 传输配置的补丁规则（[`transport_patch`]）。

use flare_im_server_runtime::auth::management::DEPLOYMENT_SCOPE_APP;
use flare_im_server_runtime::auth::management::permission::{HOOKS_DEPLOYMENT_WRITE, HOOKS_WRITE};

use super::{HookConfigItem, HookSelectorConfig};

mod transport_patch;
#[cfg(test)]
mod transport_patch_tests;

pub use transport_patch::{
    HookTransportRequest, READ_BACK_VALUE_MASK, TARGET_CHANGED, WEBHOOK_CLEAR_SECRET_KEY,
};

/// 部署开出网之前，应用 Hook 建不出来（H3）。
pub const APPLICATION_HOOKS_UNAVAILABLE: &str = "application hooks are not available: they need outbound validation, an egress switch and quotas, which this deployment does not have";

/// Hook 配置用例的失败；入口按种类映射成状态码，原因原样作为消息。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HookConfigError {
    InvalidArgument(String),
    NotFound(String),
    AlreadyExists(String),
    FailedPrecondition(String),
    PermissionDenied(String),
    Unavailable(String),
    Internal(String),
    /// 同一幂等键带了不同的请求。
    IdempotencyConflict,
}

impl HookConfigError {
    pub fn invalid(reason: impl Into<String>) -> Self {
        Self::InvalidArgument(reason.into())
    }
}

impl std::fmt::Display for HookConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidArgument(reason)
            | Self::NotFound(reason)
            | Self::AlreadyExists(reason)
            | Self::FailedPrecondition(reason)
            | Self::PermissionDenied(reason)
            | Self::Unavailable(reason)
            | Self::Internal(reason) => f.write_str(reason),
            Self::IdempotencyConflict => f.write_str("idempotency key already used"),
        }
    }
}

impl std::error::Error for HookConfigError {}

pub type HookConfigResult<T> = std::result::Result<T, HookConfigError>;

/// 这次操作动的是配置还是只读。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HookAccess {
    Read,
    Write,
}

/// 入口从验过的员工签名得出的授权：签名里的应用、是不是平台员工、签的是哪个权限码。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HookScopeGrant {
    pub app_id: String,
    /// 签的是平台范围，且是平台员工（没有租户）。
    pub platform: bool,
    pub permission: Option<String>,
}

impl HookScopeGrant {
    /// 调用方自己的范围：`None` 是平台。
    pub fn scope(&self) -> Option<&str> {
        (self.app_id != DEPLOYMENT_SCOPE_APP).then_some(self.app_id.as_str())
    }

    fn signed_write_code(&self, code: &str) -> HookConfigResult<()> {
        if self.permission.as_deref() == Some(code) {
            return Ok(());
        }
        Err(HookConfigError::PermissionDenied(
            "this hook scope needs another write permission".into(),
        ))
    }

    /// 平台范围要平台员工；写还要平台写码。
    pub fn require_platform(&self, access: HookAccess) -> HookConfigResult<()> {
        if !self.platform {
            return Err(HookConfigError::PermissionDenied(
                "platform hooks are for platform staff only".into(),
            ));
        }
        match access {
            HookAccess::Read => Ok(()),
            HookAccess::Write => self.signed_write_code(HOOKS_DEPLOYMENT_WRITE),
        }
    }

    /// 范围是 `app_id`：空是平台，否则必须是签名里的应用；写还要对应范围的写码。
    pub fn require(&self, app_id: &str, access: HookAccess) -> HookConfigResult<()> {
        if app_id.is_empty() {
            return self.require_platform(access);
        }
        if app_id != self.app_id {
            return Err(HookConfigError::PermissionDenied(
                "staff app mismatch".into(),
            ));
        }
        match access {
            HookAccess::Read => Ok(()),
            HookAccess::Write => self.signed_write_code(HOOKS_WRITE),
        }
    }
}

/// 库里的一条 Hook 配置。`app_id` 为 `None`（或空串）是平台行。
#[derive(Debug, Clone)]
pub struct StoredHookConfig {
    pub id: i64,
    pub app_id: Option<String>,
    pub hook_type: String,
    pub item: HookConfigItem,
}

impl StoredHookConfig {
    /// 这一行的范围：空串和 NULL 都是平台。
    pub fn scope(&self) -> Option<&str> {
        self.app_id.as_deref().filter(|app| !app.is_empty())
    }
}

/// 一个服务启动时写下的部署 Hook 摘要（只读展示）。
#[derive(Debug, Clone)]
pub struct HookDeploymentProfile {
    pub service: String,
    pub source: String,
    pub instance_id: String,
    pub loaded_at_ms: i64,
    pub hooks: Vec<DeploymentHookSummary>,
}

#[derive(Debug, Clone)]
pub struct DeploymentHookSummary {
    pub name: String,
    pub hook_type: String,
    pub description: String,
    pub enabled: bool,
    pub order: i32,
    pub required: bool,
    pub timeout_ms: i64,
    pub target_type: String,
    pub target_endpoint: String,
    pub selector: HookSelectorConfig,
}

#[cfg(test)]
mod grant_tests {
    use super::*;

    fn grant(app: &str, permission: &str, platform: bool) -> HookScopeGrant {
        HookScopeGrant {
            app_id: app.into(),
            platform,
            permission: Some(permission.into()),
        }
    }

    /// 平台范围要平台员工、平台应用；写还要平台写码。应用的写码开不了平台，平台的写码开不了应用。
    #[test]
    fn each_write_code_opens_only_its_own_scope() {
        let platform = grant(DEPLOYMENT_SCOPE_APP, HOOKS_DEPLOYMENT_WRITE, true);
        assert!(platform.require("", HookAccess::Write).is_ok());
        assert!(platform.require("", HookAccess::Read).is_ok());
        assert!(platform.require("acme", HookAccess::Write).is_err());

        let application = grant("acme", HOOKS_WRITE, false);
        assert!(application.require("acme", HookAccess::Write).is_ok());
        for access in [HookAccess::Read, HookAccess::Write] {
            assert!(matches!(
                application.require("", access),
                Err(HookConfigError::PermissionDenied(_))
            ));
        }

        // 平台范围的写码配上应用，或租户员工，都不算平台。
        let misplaced = grant("acme", HOOKS_DEPLOYMENT_WRITE, false);
        assert!(misplaced.require("", HookAccess::Write).is_err());
        assert!(misplaced.require("acme", HookAccess::Write).is_err());
        let tenant = grant(DEPLOYMENT_SCOPE_APP, HOOKS_DEPLOYMENT_WRITE, false);
        assert!(tenant.require("", HookAccess::Read).is_err());

        // 叫 platform 的应用用应用写码，写不了平台行。
        let named_platform = grant(DEPLOYMENT_SCOPE_APP, HOOKS_WRITE, true);
        assert!(named_platform.require("", HookAccess::Write).is_err());
        assert!(
            named_platform
                .require(DEPLOYMENT_SCOPE_APP, HookAccess::Write)
                .is_ok()
        );
    }
}
