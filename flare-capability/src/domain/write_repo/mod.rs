//! 写仓储端口：租户投影、插件注册表、插件实体绑定、实体生命周期与租户通知 outbox。

pub mod entity_lifecycle;
pub mod plugin_registry;
pub mod plugin_state;
pub mod tenant_notice_outbox;

/// 租户投影仓储：按 version 幂等写入 `tenants` 表，并回答本地持有的版本。
///
/// 用 `async_trait`：实现被 tonic 服务持有并跨线程执行，future 必须是 `Send`。
#[async_trait::async_trait]
pub trait TenantProjectionRepository: Send + Sync {
    async fn replace_plugins(
        &self,
        _projection: &flare_im_core_capability_core::plugin::runtime::PluginProjection,
    ) -> flare_im_server_runtime::error::Result<crate::domain::aggregate::TenantProjectionOutcome>
    {
        Err(flare_im_server_runtime::error::FlareError::system(
            "plugin projection store unavailable",
        ))
    }
    async fn plugin_versions(
        &self,
        _app_ids: &[String],
    ) -> flare_im_server_runtime::error::Result<Vec<(String, u64)>> {
        Ok(vec![])
    }
    /// Validated full app snapshot; replace keys and version atomically. Empty
    /// snapshots keep their watermarks, and old/equal versions do nothing.
    async fn replace_credentials(
        &self,
        snapshot: &flare_im_server_runtime::auth::credential_snapshot::CredentialSnapshot,
    ) -> flare_im_server_runtime::error::Result<crate::domain::aggregate::TenantProjectionOutcome>;

    async fn credential_versions(
        &self,
        app_ids: &[String],
    ) -> flare_im_server_runtime::error::Result<Vec<(String, u64)>>;

    /// 仅当来件 `version` 大于本地版本时写入；返回是否接受与写入后的本地版本。
    async fn upsert_if_newer(
        &self,
        record: &crate::domain::aggregate::TenantProjectionRecord,
    ) -> flare_im_server_runtime::error::Result<crate::domain::aggregate::TenantProjectionOutcome>;

    /// 本地持有的租户版本；`tenant_ids` 为空表示全部。未投影的租户不出现在结果里。
    async fn versions(
        &self,
        tenant_ids: &[String],
    ) -> flare_im_server_runtime::error::Result<Vec<(String, u64)>>;

    /// 仅当来件 `version` 大于本地版本时写入 `tenant_client_policy`，并在同一事务里排队水位前进
    /// 欠下的租户通知（[`tenant_notice_outbox`]）；水位不回退。
    async fn upsert_client_policy(
        &self,
        record: &crate::domain::aggregate::ClientPolicyRecord,
    ) -> flare_im_server_runtime::error::Result<crate::domain::aggregate::TenantProjectionOutcome>;

    /// 本地持有的客户端策略版本；`app_ids` 为空表示全部。
    async fn client_policy_versions(
        &self,
        app_ids: &[String],
    ) -> flare_im_server_runtime::error::Result<Vec<(String, u64)>>;
}
