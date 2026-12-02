//! 租户投影（控制面 → 核）的领域记录与校验。
//!
//! 核不解释 `settings_json`，只透传存进 `tenants.config`；核只执行 `quota.core`，其余配额原样存储。

use flare_im_core_contracts::domain::tenant::{TenantQuota, TenantStatus};

/// 一条待写入的租户投影。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TenantProjectionRecord {
    pub tenant_id: String,
    pub name: String,
    pub status: TenantStatus,
    pub quota: TenantQuota,
    /// 控制面 `settings_json`（已校验为 JSON 对象文本；空 → `{}`）。
    pub settings_json: String,
    /// 控制面全局单调版本，必须 ≥ 1。
    pub version: u64,
}

/// 校验失败原因（映射为 gRPC `InvalidArgument`）。
///
/// 手写 `Display` 而不派生 thiserror：IM 生产代码统一走 flare_im_server_runtime 的错误基座，
/// 架构测试 `error_boundary` 禁止在这里引入第二套错误宏。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TenantProjectionValidationError {
    InvalidTenantId(String),
    InvalidStatus(i32),
    ZeroVersion,
    InvalidSettings(String),
}

impl std::fmt::Display for TenantProjectionValidationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidTenantId(id) => {
                write!(
                    f,
                    "im_tenant_id must match ^[0-9A-Za-z_-]{{1,32}}$ (got `{id}`)"
                )
            }
            Self::InvalidStatus(status) => {
                write!(
                    f,
                    "status must be ACTIVE / SUSPENDED / DELETING (got {status})"
                )
            }
            Self::ZeroVersion => f.write_str("version must be >= 1"),
            Self::InvalidSettings(reason) => {
                write!(f, "settings_json must be a JSON object: {reason}")
            }
        }
    }
}

impl std::error::Error for TenantProjectionValidationError {}

impl TenantProjectionRecord {
    /// `tenants.quota` 列的 JSON 文本（固定 schema，与业务侧一致）。
    pub fn quota_json(&self) -> String {
        serde_json::to_string(&self.quota).unwrap_or_else(|_| "{}".to_string())
    }
}

/// 幂等写入结果。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TenantProjectionOutcome {
    /// `true` = 本次写入生效；`false` = 本地版本不低于来件，来件被丢弃。
    pub accepted: bool,
    /// 写入后（或丢弃时）本地持有的版本。
    pub current_version: u64,
}
