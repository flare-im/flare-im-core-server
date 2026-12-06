//! 推送代理的命令侧：入队并记任务状态、设备绑定的登记与吊销、到达回执进决策链。

use std::sync::Arc;

use flare_im_core_contracts::Ctx;
use flare_im_core_contracts::domain::device_handoff::DeviceHandoff;
use flare_im_core_contracts::push_trace::{PushTraceEntry, TraceStage, trace_key};
use flare_im_core_service_kit::metrics::PushProxyMetrics;
use flare_im_core_service_kit::push_trace::PushTraceRecorder;
use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, Result};
use tracing::instrument;

use crate::application::commands::{
    InspectDeviceBinding, RegisterDeviceBinding, ReportPushReceipts, RevokeDeviceBindings,
    SubmitPush,
};
use crate::domain::aggregate::device_binding::{BindingError, BindingView};
use crate::domain::ports::{DeviceBindingRegistry, PushEnqueuePort, PushTaskStatusRecorder};
use crate::domain::{PushSubmission, PushSubmissionKind, TASK_STATUS_QUEUED};

#[derive(Clone)]
pub struct PushProxyCommandHandler {
    publisher: Arc<dyn PushEnqueuePort>,
    task_status: Arc<dyn PushTaskStatusRecorder>,
    device_bindings: Arc<dyn DeviceBindingRegistry>,
    /// 到达回执写进推送决策链；未接线时不记。
    trace: PushTraceRecorder,
    /// 到达回执的计数；未接线时不计。
    metrics: Option<Arc<PushProxyMetrics>>,
}

impl PushProxyCommandHandler {
    pub fn new(
        publisher: Arc<dyn PushEnqueuePort>,
        task_status: Arc<dyn PushTaskStatusRecorder>,
        device_bindings: Arc<dyn DeviceBindingRegistry>,
    ) -> Self {
        Self {
            publisher,
            task_status,
            device_bindings,
            trace: PushTraceRecorder::disabled(),
            metrics: None,
        }
    }

    /// 接入到达回执的去处：推送决策链与 `flare_push_receipts_total`。
    pub fn with_receipts(
        mut self,
        trace: PushTraceRecorder,
        metrics: Arc<PushProxyMetrics>,
    ) -> Self {
        self.trace = trace;
        self.metrics = Some(metrics);
        self
    }

    /// 生成任务 ID，随记录一起入队，再记下任务已入队；返回任务 ID。
    /// 能力包只在线投递、投完即弃，没有可查的状态，不记。
    #[instrument(skip(self, ctx, push), fields(kind = ?push.kind, user_count = push.user_count))]
    pub async fn submit_push(&self, ctx: &Ctx, push: SubmitPush) -> Result<String> {
        let submission = PushSubmission {
            kind: push.kind,
            task_id: uuid::Uuid::new_v4().to_string(),
            user_count: push.user_count,
            encoded: push.encoded,
        };
        self.publisher.publish_push(ctx, &submission).await?;
        if submission.kind != PushSubmissionKind::Capability {
            let app_id = ctx.app_id().ok_or_else(|| {
                ErrorBuilder::new(
                    ErrorCode::PermissionDenied,
                    "verified app required for push task status",
                )
                .build_error()
            })?;
            self.task_status
                .save_task_status(app_id, &submission.task_id, TASK_STATUS_QUEUED)
                .await?;
        }
        Ok(submission.task_id)
    }

    #[instrument(skip(self, ctx, handoff), fields(pending = handoff.pending.len()))]
    pub async fn enqueue_device_handoff(&self, ctx: &Ctx, handoff: &DeviceHandoff) -> Result<()> {
        self.publisher.publish_device_handoff(ctx, handoff).await
    }

    pub async fn register_device_binding(
        &self,
        command: RegisterDeviceBinding,
    ) -> std::result::Result<(), BindingError> {
        let token = command.registration.into_push_token(command.app_id);
        self.device_bindings
            .register(&token, &command.expected_version, command.expires_at_ms)
            .await
    }

    pub async fn inspect_device_binding(
        &self,
        command: InspectDeviceBinding,
    ) -> std::result::Result<BindingView, BindingError> {
        self.device_bindings
            .inspect(
                &command.app_id,
                &command.user_id,
                &command.provider,
                &command.device_id,
                &command.binding_id,
            )
            .await
    }

    pub async fn revoke_device_binding(
        &self,
        revocation_token: &str,
    ) -> std::result::Result<(), BindingError> {
        self.device_bindings.revoke(revocation_token).await
    }

    /// 可以重复调用：已经吊销的绑定不会再被数到，返回 0 也是成功。
    #[instrument(skip(self, command))]
    pub async fn revoke_device_bindings(
        &self,
        command: RevokeDeviceBindings,
    ) -> std::result::Result<u32, BindingError> {
        let revoked = self
            .device_bindings
            .revoke_bindings(
                &command.app_id,
                &command.user_id,
                &command.device_id,
                command.registered_before,
            )
            .await?;
        tracing::info!(
            app_id = %command.app_id,
            user_id = %command.user_id,
            device_id = %revoked_device_label(&command.device_id),
            reason = %command.reason,
            revoked,
            "Revoked device push bindings"
        );
        Ok(revoked)
    }

    /// 每条回执进决策链（`receipt`）与 `flare_push_receipts_total`；返回记下了几条。
    #[instrument(skip(self, command), fields(receipts = command.receipts.len()))]
    pub fn report_push_receipts(&self, command: ReportPushReceipts) -> u32 {
        let received_ms = chrono::Utc::now().timestamp_millis();
        let app_version = command.app_version.as_str();
        for receipt in &command.receipts {
            let key = trace_key(&receipt.message_id, &receipt.conversation_id, receipt.seq);
            let mut entry =
                PushTraceEntry::new(received_ms, TraceStage::Receipt, &command.device_id)
                    .with_conversation(&receipt.conversation_id)
                    .with("provider", receipt.provider)
                    .with("path", receipt.path)
                    .with("app_version", app_version);
            if receipt.received_at_ms > 0 {
                entry = entry.with("received_at_ms", receipt.received_at_ms.to_string());
            }
            if !receipt.disposition.is_empty() {
                entry = entry.with("disposition", receipt.disposition.as_str());
            }
            self.trace
                .record(&command.app_id, &command.user_id, &key, entry);
            if let Some(metrics) = &self.metrics {
                metrics.record_receipt(receipt.provider, app_version, receipt.path);
            }
        }
        u32::try_from(command.receipts.len()).unwrap_or(u32::MAX)
    }
}

/// 日志里的设备：空的设备 ID 记成 `all`。
fn revoked_device_label(device_id: &str) -> &str {
    if device_id.is_empty() {
        "all"
    } else {
        device_id
    }
}

#[cfg(test)]
mod tests;
