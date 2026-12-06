//! Hook 配置、点位目录、部署摘要与执行证据的员工查询。执行统计与记录经
//! [`HookExecutionRepository`] 读 `hook_executions`（按范围与 Hook 限定，计数按采样权重加权）。

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use flare_im_core_hooks::hooks::execution::execution_hook_id;
use flare_im_core_hooks::hooks::{HOOK_POINTS, HookPointDescriptor};
use flare_im_server_runtime::error::{ErrorCode, FlareError};

use crate::application::queries::hook_config::{
    GetHookConfig, GetHookStatistics, HookConfigPage, ListHookConfigs, ListHookExecutions,
};
use crate::domain::aggregate::{
    HookAccess, HookConfigError, HookConfigResult, HookDeploymentProfile, HookExecutionFilter,
    HookExecutionScope, HookExecutionStatistics, HookExecutionTimeRange, HookScopeGrant,
    StoredHookConfig, StoredHookExecution,
};
use crate::domain::read_repo::{HookConfigReadRepository, HookExecutionRepository};

/// 统计没给时间范围时取最近 24 小时。
const STATISTICS_DEFAULT_SPAN: Duration = Duration::from_secs(86_400);
/// 执行记录没给时间范围时取保留期上限内的全部（90 天）。
const EXECUTIONS_DEFAULT_SPAN: Duration = Duration::from_secs(90 * 86_400);
const MAX_CONFIG_PAGE: usize = 1_000;

pub struct HookConfigQueryHandler {
    configs: Arc<dyn HookConfigReadRepository>,
    executions: Arc<dyn HookExecutionRepository>,
}

impl HookConfigQueryHandler {
    pub fn new(
        configs: Arc<dyn HookConfigReadRepository>,
        executions: Arc<dyn HookExecutionRepository>,
    ) -> Self {
        Self {
            configs,
            executions,
        }
    }

    /// 一条配置；它的范围必须是调用方能读的。
    pub async fn get(&self, query: GetHookConfig) -> HookConfigResult<StoredHookConfig> {
        let stored = find_hook(&*self.configs, &query.grant, &query.hook_id).await?;
        query.grant.require(
            stored.app_id.as_deref().unwrap_or_default(),
            HookAccess::Read,
        )?;
        Ok(stored)
    }

    /// 调用方自己范围里的配置。应用的列表不含平台行，平台 Hook 的目标不给应用看。
    pub async fn list(&self, query: ListHookConfigs) -> HookConfigResult<HookConfigPage> {
        let scope = query.grant.scope();
        query
            .grant
            .require(scope.unwrap_or_default(), HookAccess::Read)?;
        let mut configs = self
            .configs
            .list(scope, query.hook_type.as_deref(), query.enabled_only)
            .await
            .map_err(|e| HookConfigError::Internal(format!("Failed to query hook configs: {e}")))?;
        let total = configs.len();
        configs.truncate(
            usize::try_from(query.limit)
                .unwrap_or(0)
                .min(MAX_CONFIG_PAGE),
        );
        Ok(HookConfigPage {
            has_more: total > configs.len(),
            total: i64::try_from(total).unwrap_or(i64::MAX),
            configs,
        })
    }

    pub fn points(&self) -> &'static [HookPointDescriptor] {
        &HOOK_POINTS
    }

    /// 部署 Hook：每个服务启动时写的摘要，只读。
    pub async fn profiles(&self) -> HookConfigResult<Vec<HookDeploymentProfile>> {
        self.configs.deployment_profiles().await.map_err(|_| {
            HookConfigError::Unavailable("hook deployment summary is unavailable".into())
        })
    }

    pub async fn statistics(
        &self,
        query: GetHookStatistics,
    ) -> HookConfigResult<HookExecutionStatistics> {
        let scope = self.evidence_scope(&query.grant, &query.hook_id).await?;
        let range = time_range(query.start_ms, query.end_ms, STATISTICS_DEFAULT_SPAN)?;
        self.executions
            .statistics(&scope, &range)
            .await
            .map_err(execution_read_error)
    }

    /// 执行记录，从新到旧；第二项说明后面还有没有。
    pub async fn executions(
        &self,
        query: ListHookExecutions,
    ) -> HookConfigResult<(Vec<StoredHookExecution>, bool)> {
        let scope = self.evidence_scope(&query.grant, &query.hook_id).await?;
        let range = time_range(query.start_ms, query.end_ms, EXECUTIONS_DEFAULT_SPAN)?;
        let limit = usize::try_from(query.limit).unwrap_or(0);
        // 多取一条判断后面还有没有。
        let mut rows = self
            .executions
            .query(&HookExecutionFilter {
                scope,
                range,
                message_id: query.message_id.filter(|id| !id.is_empty()),
                success_only: query.success_only,
                limit: u32::try_from(limit + 1).unwrap_or(u32::MAX),
            })
            .await
            .map_err(execution_read_error)?;
        let has_more = rows.len() > limit;
        rows.truncate(limit);
        Ok((rows, has_more))
    }

    /// 统计与执行记录的范围。应用员工先核对这条 Hook 属于自己；平台范围还能按名字查部署 Hook：
    /// 它们不在 `hook_configs` 里，执行记录按名字归属。
    async fn evidence_scope(
        &self,
        grant: &HookScopeGrant,
        hook_id: &str,
    ) -> HookConfigResult<HookExecutionScope> {
        if !grant.platform {
            if hook_id.trim().is_empty() {
                return Err(HookConfigError::invalid(
                    "hook_id required for app-scoped operation",
                ));
            }
            self.get(GetHookConfig {
                grant: grant.clone(),
                hook_id: hook_id.to_owned(),
            })
            .await?;
        }
        let scope = grant.scope();
        if hook_id.is_empty() {
            return Err(HookConfigError::invalid("hook_id is required"));
        }
        let by_name = parse_hook_id(hook_id)?;
        let stored = match by_name {
            None => {
                self.configs
                    .get_by_id(hook_id.parse().unwrap_or_default())
                    .await
            }
            Some((hook_type, name)) => self.configs.get_by_name(scope, hook_type, name).await,
        }
        .map_err(|e| HookConfigError::Internal(format!("Failed to get hook config: {e}")))?;
        let Some(stored) = stored else {
            if let (None, Some((hook_type, name))) = (scope, by_name)
                && self
                    .configs
                    .global_name_exists(hook_type, name)
                    .await
                    .map_err(|e| {
                        HookConfigError::Internal(format!("Failed to check hook name: {e}"))
                    })?
            {
                return Ok(HookExecutionScope {
                    app_id: None,
                    hook_type: hook_type.to_string(),
                    hook_name: name.to_string(),
                    hook_id: execution_hook_id(hook_type, name, None),
                });
            }
            return Err(HookConfigError::NotFound("Hook config not found".into()));
        };
        if stored.scope() != scope {
            return Err(HookConfigError::PermissionDenied(
                "hook belongs to another app".into(),
            ));
        }
        Ok(HookExecutionScope {
            app_id: scope.map(str::to_string),
            hook_id: execution_hook_id(&stored.hook_type, &stored.item.name, Some(stored.id)),
            hook_type: stored.hook_type,
            hook_name: stored.item.name,
        })
    }
}

/// 数字 id 为 `None`，否则拆成 `(hook_type, name)`。
fn parse_hook_id(hook_id: &str) -> HookConfigResult<Option<(&str, &str)>> {
    if hook_id.parse::<i64>().is_ok() {
        return Ok(None);
    }
    hook_id.split_once(':').map(Some).ok_or_else(|| {
        HookConfigError::invalid("Invalid hook_id format, expected numeric id or 'hook_type:name'")
    })
}

/// 按数字 id（任意范围）或 `hook_type:name`（调用方自己的范围）找一条配置，不核对范围。
pub(crate) async fn find_hook(
    configs: &dyn HookConfigReadRepository,
    grant: &HookScopeGrant,
    hook_id: &str,
) -> HookConfigResult<StoredHookConfig> {
    if hook_id.is_empty() {
        return Err(HookConfigError::invalid("hook_id is required"));
    }
    match parse_hook_id(hook_id)? {
        None => configs.get_by_id(hook_id.parse().unwrap_or_default()).await,
        Some((hook_type, name)) => configs.get_by_name(grant.scope(), hook_type, name).await,
    }
    .map_err(|e| HookConfigError::Internal(format!("Failed to get hook config: {e}")))?
    .ok_or_else(|| HookConfigError::NotFound("Hook config not found".into()))
}

/// 时间越界（负数、晚于 9999 年末）或倒置为无效参数。
fn time_range(
    start_ms: Option<i64>,
    end_ms: Option<i64>,
    default_span: Duration,
) -> HookConfigResult<HookExecutionTimeRange> {
    HookExecutionTimeRange::from_millis(start_ms, end_ms, SystemTime::now(), default_span)
        .map_err(HookConfigError::invalid)
}

/// 读执行记录失败：存储层判为无效参数的（时间换算越界）为无效参数，其余为存储不可用。错误原文
/// 不进应答。
fn execution_read_error(error: FlareError) -> HookConfigError {
    if error.code() == Some(ErrorCode::InvalidParameter) {
        HookConfigError::invalid("time is out of range")
    } else {
        HookConfigError::Unavailable("hook execution storage is unavailable".into())
    }
}

#[cfg(test)]
#[path = "hook_config_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "hook_config_pg_tests.rs"]
mod pg_tests;
