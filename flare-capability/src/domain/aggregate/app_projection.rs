//! 应用投影（控制面 → 核）的领域记录与校验。
//!
//! 核不解释 `settings_json`，只透传存进 `apps.config`；核只执行 `quota.core`，其余配额原样存储。

use flare_im_core_capability_core::plugin::runtime::PluginProjection;
use flare_im_core_contracts::domain::app::{AppQuota, AppStatus};

/// 一条待写入的应用投影。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppProjectionRecord {
    pub app_id: String,
    pub name: String,
    pub status: AppStatus,
    pub quota: AppQuota,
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
pub enum AppProjectionValidationError {
    InvalidAppId(String),
    InvalidStatus(i32),
    ZeroVersion,
    InvalidSettings(String),
}

impl std::fmt::Display for AppProjectionValidationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidAppId(id) => {
                write!(f, "app_id must match ^[0-9A-Za-z_-]{{1,32}}$ (got `{id}`)")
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

impl std::error::Error for AppProjectionValidationError {}

impl AppProjectionRecord {
    /// `apps.quota` 列的 JSON 文本（固定 schema，与业务侧一致）。
    pub fn quota_json(&self) -> String {
        serde_json::to_string(&self.quota).unwrap_or_else(|_| "{}".to_string())
    }
}

/// 幂等写入结果。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AppProjectionOutcome {
    /// `true` = 本次写入生效；`false` = 本地版本不低于来件，来件被丢弃。
    pub accepted: bool,
    /// 写入后（或丢弃时）本地持有的版本。
    pub current_version: u64,
}

/// Whether `next` only renews the lease of `stored`, which was still valid when `next` was
/// issued: a new version, issue time and validity windows over the same plugins, grants,
/// features and bindings. Clients would read the same catalog, so it is not announced.
pub fn renews_plugin_lease(stored: &PluginProjection, next: &PluginProjection) -> bool {
    let unleased = |projection: &PluginProjection| {
        let mut projection = projection.clone();
        (
            projection.version,
            projection.issued_at_ms,
            projection.valid_until_ms,
        ) = (0, 0, 0);
        for plugin in &mut projection.plugins {
            (plugin.grant.valid_from_ms, plugin.grant.valid_until_ms) = (0, 0);
        }
        projection
    };
    stored.valid_until_ms > next.issued_at_ms && unleased(stored) == unleased(next)
}

#[cfg(test)]
mod tests {
    use super::*;
    use flare_im_core_capability_core::plugin::authorization::AppPluginGrant;
    use flare_im_core_capability_core::plugin::runtime::{ProjectedLifecycle, ProjectedPlugin};

    fn projection(version: u64, issued_at_ms: i64) -> PluginProjection {
        let valid_until_ms = issued_at_ms + 30_000;
        PluginProjection {
            app_id: "app-a".into(),
            tenant_id: Some("tenant-1".into()),
            version,
            issued_at_ms,
            valid_until_ms,
            plugins: vec![ProjectedPlugin {
                grant: AppPluginGrant {
                    grant_id: "grant-1".into(),
                    revision: 1,
                    app_id: "app-a".into(),
                    plugin_id: "plugin.poll".into(),
                    plugin_version: "1.0.0".into(),
                    manifest_digest: "sha256:aa".into(),
                    approved_operations: Default::default(),
                    approved_permissions: Default::default(),
                    approved_data_scopes: Default::default(),
                    enabled: true,
                    revoked: false,
                    suspended: false,
                    valid_from_ms: issued_at_ms,
                    valid_until_ms,
                },
                lifecycle: ProjectedLifecycle::Installed,
                export_until_ms: None,
                features: Default::default(),
                web_bundles: Vec::new(),
            }],
            bindings: Vec::new(),
        }
    }

    #[test]
    fn only_a_renewal_of_a_still_valid_projection_is_a_lease_renewal() {
        let stored = projection(1, 1_000);
        assert!(renews_plugin_lease(&stored, &projection(2, 11_000)));

        let mut disabled = projection(2, 11_000);
        disabled.plugins[0].grant.enabled = false;
        assert!(!renews_plugin_lease(&stored, &disabled));

        let mut feature = projection(2, 11_000);
        feature.plugins[0].features.insert("send".into(), true);
        assert!(!renews_plugin_lease(&stored, &feature));

        // The stored lease ran out before the renewal: clients saw the catalog lapse.
        assert!(!renews_plugin_lease(&stored, &projection(2, 31_000)));
    }
}
