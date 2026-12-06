//! 推送代理的查询侧：推送任务的粗粒度状态、员工查推送决策链。

use std::sync::Arc;

use flare_im_core_contracts::Ctx;
use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, Result};

use crate::application::queries::{PushTraceLookup, PushTraceQuery};
use crate::domain::aggregate::push_trace::{PushTraceRead, TraceReadUnavailable};
use crate::domain::ports::{PushTaskStatusPort, PushTraceReader};

#[derive(Clone)]
pub struct PushProxyQueryHandler {
    task_status: Arc<dyn PushTaskStatusPort>,
    traces: Arc<dyn PushTraceReader>,
}

impl PushProxyQueryHandler {
    pub fn new(task_status: Arc<dyn PushTaskStatusPort>, traces: Arc<dyn PushTraceReader>) -> Self {
        Self {
            task_status,
            traces,
        }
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
