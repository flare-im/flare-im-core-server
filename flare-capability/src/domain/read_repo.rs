//! 读仓储端口：插件授权与事件目录、应用运行时、Hook 执行证据（读与保留期清理）。

/// Local, durable authorization. No Marketplace call is permitted on this port.
#[derive(Default)]
pub struct PluginEventDirectory {
    /// Desired, approved subscriptions, retained when their deployment is temporarily absent.
    pub subscriptions: std::collections::BTreeSet<(String, String)>,
    /// Enabled bindings whose release is not yet available. They retain retries without
    /// preventing other bindings from receiving the event.
    pub unavailable_grants: std::collections::BTreeSet<String>,
    /// Current routing facts. `None` cannot erase a desired subscription.
    pub routes: Option<
        std::sync::Arc<flare_im_core_capability_core::plugin::runtime::PluginRuntimeSnapshot>,
    >,
}

#[async_trait::async_trait]
pub trait PluginAuthorizationReader: Send + Sync {
    async fn event_directory(
        &self,
        _app: &str,
    ) -> flare_im_server_runtime::error::Result<PluginEventDirectory> {
        Err(flare_im_server_runtime::error::FlareError::system(
            "plugin event directory unavailable",
        ))
    }
    async fn plugin_snapshot(
        &self,
        app: &str,
    ) -> flare_im_server_runtime::error::Result<
        Option<
            std::sync::Arc<flare_im_core_capability_core::plugin::runtime::PluginRuntimeSnapshot>,
        >,
    >;
    /// Whether the application has a plugin projection its control plane stopped renewing:
    /// `plugin_snapshot` then answers `None`, yet nothing was uninstalled. Clients are told
    /// the plugins cannot be read for now, never that none is installed. A reader without
    /// durable projections has nothing to lapse.
    async fn plugin_projection_lapsed(
        &self,
        _app: &str,
    ) -> flare_im_server_runtime::error::Result<bool> {
        Ok(false)
    }
    /// Durable activation of the effective grant/configuration. A reader that cannot prove
    /// this boundary cannot disclose historical events. Lease renewal never advances it.
    async fn event_active_since_ms(
        &self,
        _app: &str,
        _grant: &str,
        _revision: u64,
        _configuration_digest: &str,
    ) -> flare_im_server_runtime::error::Result<Option<i64>> {
        Ok(None)
    }
}

pub struct CredentialSnapshotPage {
    pub version: u64,
    pub keys: Vec<(
        String,
        flare_im_server_runtime::auth::credential_snapshot::CredentialKeyRecord,
    )>,
    pub next_key_id: Option<String>,
}

#[async_trait::async_trait]
pub trait GatewayCredentialReader: Send + Sync {
    async fn version(&self) -> flare_im_server_runtime::error::Result<u64>;

    // Read no keys if the preceding page's version differs from the current one.
    async fn page(
        &self,
        version: Option<u64>,
        after_key_id: &str,
    ) -> flare_im_server_runtime::error::Result<CredentialSnapshotPage>;
}

/// 应用运行时只读（管理员查看本进程持有的投影）。与写路径分开，读侧不需要写权限。
#[async_trait::async_trait]
pub trait AppRuntimeReader: Send + Sync {
    /// 本地 `apps` 表里的该应用；没有这一行返回 `None`。
    async fn app_runtime(
        &self,
        app_id: &str,
    ) -> flare_im_server_runtime::error::Result<Option<crate::domain::aggregate::AppRuntimeView>>;
}

/// Hook 执行证据的读与保留期端口（`hook_executions`）。写入方是 Ingest；这里是
/// `hook_config.get_statistics` / `query_executions` 与保留期清理，读都按应用与 Hook 限定。
#[async_trait::async_trait]
pub trait HookExecutionRepository: Send + Sync {
    /// 删除执行时间早于 `cutoff` 的至多 `limit` 行（最旧的先删），返回删除的行数。
    async fn delete_executed_before(
        &self,
        cutoff: std::time::SystemTime,
        limit: u32,
    ) -> flare_im_server_runtime::error::Result<u64>;

    /// 一个应用的一条 Hook 在一段时间里的统计（按 `sample_weight` 加权）。
    async fn statistics(
        &self,
        scope: &crate::domain::aggregate::HookExecutionScope,
        range: &crate::domain::aggregate::HookExecutionTimeRange,
    ) -> flare_im_server_runtime::error::Result<crate::domain::aggregate::HookExecutionStatistics>;

    /// 按条件查执行记录，从新到旧，至多 `filter.limit` 条。
    async fn query(
        &self,
        filter: &crate::domain::aggregate::HookExecutionFilter,
    ) -> flare_im_server_runtime::error::Result<Vec<crate::domain::aggregate::StoredHookExecution>>;
}

/// Hook 配置的读端口（`hook_configs` 与部署摘要）。
#[async_trait::async_trait]
pub trait HookConfigReadRepository: Send + Sync {
    async fn get_by_id(
        &self,
        id: i64,
    ) -> flare_im_server_runtime::error::Result<Option<crate::domain::aggregate::StoredHookConfig>>;

    /// `scope` 为 `None` 时找平台行。
    async fn get_by_name(
        &self,
        scope: Option<&str>,
        hook_type: &str,
        name: &str,
    ) -> flare_im_server_runtime::error::Result<Option<crate::domain::aggregate::StoredHookConfig>>;

    /// 这个类型、这个名字有没有被平台行（停用的也算）或部署摘要里的 Hook 占用。
    async fn global_name_exists(
        &self,
        hook_type: &str,
        name: &str,
    ) -> flare_im_server_runtime::error::Result<bool>;

    /// 一个范围自己的 Hook（`None` 为平台），按类型、先后、id 排序。
    async fn list(
        &self,
        scope: Option<&str>,
        hook_type: Option<&str>,
        enabled_only: bool,
    ) -> flare_im_server_runtime::error::Result<Vec<crate::domain::aggregate::StoredHookConfig>>;

    /// 部署摘要，每个服务一行。
    async fn deployment_profiles(
        &self,
    ) -> flare_im_server_runtime::error::Result<Vec<crate::domain::aggregate::HookDeploymentProfile>>;
}
