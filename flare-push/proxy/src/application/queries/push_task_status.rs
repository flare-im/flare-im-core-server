//! 查询侧：Redis 粗粒度任务状态（供 QueryPushStatus）。

use std::sync::Arc;

use flare_im_core_contracts::Ctx;
use flare_im_server_runtime::error::Result;

use crate::domain::ports::PushTaskStatusPort;

#[derive(Clone)]
pub struct PushTaskStatusQuery {
    store: Arc<dyn PushTaskStatusPort>,
}

impl PushTaskStatusQuery {
    pub fn new(store: Arc<dyn PushTaskStatusPort>) -> Self {
        Self { store }
    }

    pub async fn get_task_status(&self, ctx: &Ctx, task_id: &str) -> Result<Option<String>> {
        let tenant_id = ctx.tenant_id().ok_or_else(|| {
            flare_im_server_runtime::error::ErrorBuilder::new(
                flare_im_server_runtime::error::ErrorCode::PermissionDenied,
                "verified tenant required for push task status",
            )
            .build_error()
        })?;
        self.store.get_task_status(tenant_id, task_id).await
    }
}
