//! 命令侧 Handler：登记消息导出任务。

use std::sync::Arc;

use flare_im_core_service_kit::audit_effects::durable::StaffAudit;
use flare_im_server_runtime::error::{ErrorCode, Result};
use flare_im_server_runtime::flare_err;
use sha2::{Digest, Sha256};
use tracing::instrument;

use crate::application::commands::CreateMessageExportCommand;
use crate::domain::aggregate::MessageExportTaskDraft;
use crate::domain::read_repo::MessageStorage;

pub struct MessageExportCommandHandler<M>
where
    M: MessageStorage + Send + Sync,
{
    storage: Arc<M>,
}

impl<M> MessageExportCommandHandler<M>
where
    M: MessageStorage + Send + Sync,
{
    pub fn new(storage: Arc<M>) -> Self {
        Self { storage }
    }

    /// 登记导出任务并写员工审计，返回任务号；同幂等键不同过滤条件由存储报冲突。
    #[instrument(skip(self, ctx, command), fields(conversation_id = %command.conversation_id))]
    pub async fn create_export_task(
        &self,
        ctx: &flare_im_server_runtime::context::Ctx,
        command: CreateMessageExportCommand,
    ) -> Result<String> {
        let draft = export_task_draft(ctx, command)?;
        self.storage
            .create_message_export_task(ctx, draft)
            .staff_audit(ctx, "storage-reader")
            .await
    }
}

fn export_task_draft(
    ctx: &flare_im_server_runtime::context::Ctx,
    command: CreateMessageExportCommand,
) -> Result<MessageExportTaskDraft> {
    let app_id = ctx
        .app_id()
        .map(str::trim)
        .filter(|app_id| !app_id.is_empty())
        .ok_or_else(|| flare_err!(ErrorCode::InvalidParameter, "app_id is required"))?
        .to_string();
    let task_id = stable_export_task_id(
        &app_id,
        ctx.user_id().unwrap_or_default(),
        &command.idempotency_key,
    );
    Ok(MessageExportTaskDraft {
        task_id,
        app_id,
        conversation_id: command.conversation_id,
        start_time: command.start_time,
        end_time: command.end_time,
        filters: command.filters,
        requested_by: ctx.user_id().map(ToOwned::to_owned),
        request_id: ctx.request_id().to_string(),
        trace_id: ctx.trace_id().to_string(),
    })
}

fn stable_export_task_id(app_id: &str, staff_id: &str, idempotency_key: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(app_id.as_bytes());
    hasher.update(b"\0");
    hasher.update(staff_id.as_bytes());
    hasher.update(b"\0");
    hasher.update(idempotency_key.as_bytes());
    let digest = hasher.finalize();
    format!("export_{:x}", &digest)[..32].to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use flare_im_server_runtime::Context;

    fn command() -> CreateMessageExportCommand {
        CreateMessageExportCommand {
            conversation_id: "conv-a".to_string(),
            start_time: 1_700_000_000,
            end_time: 1_700_060_000,
            filters: Vec::new(),
            idempotency_key: "export-key".to_string(),
        }
    }

    #[test]
    fn export_task_draft_uses_stable_request_identity() {
        let ctx = Arc::new(Context::with_request_id("req-export").with_app_id("app-a"));

        let first = export_task_draft(&ctx, command()).expect("first draft");
        let second = export_task_draft(&ctx, command()).expect("second draft");

        assert_eq!(first.task_id, second.task_id);
        assert!(first.task_id.starts_with("export_"));
        assert_eq!(first.app_id, "app-a");
        assert_eq!(first.conversation_id, "conv-a");
    }

    #[test]
    fn export_task_draft_requires_the_context_app() {
        let ctx = Arc::new(Context::with_request_id("req-export"));
        let error = export_task_draft(&ctx, command()).expect_err("app required");
        assert_eq!(error.code(), Some(ErrorCode::InvalidParameter));
    }
}
