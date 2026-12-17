//! 推送代理的查询侧：推送任务的粗粒度状态、员工查推送决策链与投递健康。

use std::sync::Arc;

use flare_im_core_contracts::Ctx;
use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, Result};

use flare_im_core_contracts::push_health::{
    PUSH_HEALTH_DAY_BUCKETS, PUSH_HEALTH_PROVIDERS, ProviderHealth, recent_hours,
};

use crate::application::queries::{PushHealthQuery, PushTraceLookup, PushTraceQuery};
use crate::domain::aggregate::push_trace::{PushTraceRead, TraceReadUnavailable};
use crate::domain::ports::{PushHealthReader, PushTaskStatusPort, PushTraceReader};

#[derive(Clone)]
pub struct PushProxyQueryHandler {
    task_status: Arc<dyn PushTaskStatusPort>,
    traces: Arc<dyn PushTraceReader>,
    health: Arc<dyn PushHealthReader>,
}

impl PushProxyQueryHandler {
    pub fn new(
        task_status: Arc<dyn PushTaskStatusPort>,
        traces: Arc<dyn PushTraceReader>,
        health: Arc<dyn PushHealthReader>,
    ) -> Self {
        Self {
            task_status,
            traces,
            health,
        }
    }

    /// 本应用每个厂商最近 1 小时与 24 小时的投递健康，厂商顺序固定。
    pub async fn push_health(
        &self,
        query: PushHealthQuery,
    ) -> std::result::Result<Vec<ProviderHealth>, TraceReadUnavailable> {
        let hours = recent_hours(
            chrono::Utc::now().timestamp_millis(),
            PUSH_HEALTH_DAY_BUCKETS,
        );
        let buckets = self
            .health
            .buckets(&query.app_id, &PUSH_HEALTH_PROVIDERS, &hours)
            .await?;
        Ok(PUSH_HEALTH_PROVIDERS
            .iter()
            .enumerate()
            .map(|(index, provider)| {
                ProviderHealth::summarize(provider, buckets.get(index).map_or(&[], Vec::as_slice))
            })
            .collect())
    }

    pub async fn task_status(&self, ctx: &Ctx, task_id: &str) -> Result<Option<String>> {
        let app_id = ctx.app_id().ok_or_else(|| {
            ErrorBuilder::new(
                ErrorCode::PermissionDenied,
                "verified app required for push task status",
            )
            .build_error()
        })?;
        self.task_status.get_task_status(app_id, task_id).await
    }

    pub async fn push_traces(
        &self,
        query: PushTraceQuery,
    ) -> std::result::Result<Vec<PushTraceRead>, TraceReadUnavailable> {
        match query.lookup {
            PushTraceLookup::Message(trace_key) => Ok(self
                .traces
                .trace(&query.app_id, &query.user_id, &trace_key)
                .await?
                .into_iter()
                .collect()),
            PushTraceLookup::Recent(limit) => {
                self.traces
                    .recent(&query.app_id, &query.user_id, limit as usize)
                    .await
            }
        }
    }
}
