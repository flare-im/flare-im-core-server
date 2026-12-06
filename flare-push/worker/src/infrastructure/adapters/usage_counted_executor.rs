//! 用量计数点（`push.attempts`）：包住不经厂商的离线推送后端（开发用的 outbox），每次投递按应用、
//! 通道与结果计一次。结果的划分与离线投递用例一致：可重试的失败会重投，其余失败进死信。
//! 厂商通道不经这里：绑定选择对每次厂商尝试按厂商计一次（`binding_delivery`）。

use std::sync::Arc;

use flare_im_core_contracts::Ctx;
use flare_im_core_contracts::domain::push_task::PushTask;
use flare_im_core_usage::{PushOutcome, UsageRecorder};
use flare_im_server_runtime::FlareError;

use crate::domain::ports::OfflinePushExecutor;

pub struct UsageCountedExecutor {
    inner: Arc<dyn OfflinePushExecutor>,
    provider: &'static str,
    usage: UsageRecorder,
}

impl UsageCountedExecutor {
    pub fn wrap(
        inner: Arc<dyn OfflinePushExecutor>,
        provider: &'static str,
        usage: UsageRecorder,
    ) -> Arc<dyn OfflinePushExecutor> {
        Arc::new(Self {
            inner,
            provider,
            usage,
        })
    }
}

#[async_trait::async_trait]
impl OfflinePushExecutor for UsageCountedExecutor {
    async fn deliver(&self, ctx: &Ctx, envelope: &PushTask) -> Result<(), FlareError> {
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            self.inner.deliver(ctx, envelope),
        )
        .await
        .unwrap_or_else(|_| {
            Err(
                crate::domain::aggregate::vendor_delivery::vendor_unavailable(
                    "offline delivery deadline; acceptance unknown",
                ),
            )
        });
        let outcome = match &result {
            Ok(()) => PushOutcome::Completed,
            Err(error) if error.is_retryable() => PushOutcome::Retryable,
            Err(_) => PushOutcome::Failed,
        };
        self.usage
            .push_attempt(&envelope.app_id, self.provider, outcome);
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flare_im_core_contracts::domain::push_task::{PushDisposition, PushTaskPayloadKind};
    use flare_im_server_runtime::context::Context;
    use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode};

    struct RecordingExecutor;

    #[async_trait::async_trait]
    impl OfflinePushExecutor for RecordingExecutor {
        async fn deliver(&self, _ctx: &Ctx, _envelope: &PushTask) -> Result<(), FlareError> {
            Ok(())
        }
    }

    struct FailingExecutor(ErrorCode);

    #[async_trait::async_trait]
    impl OfflinePushExecutor for FailingExecutor {
        async fn deliver(&self, _ctx: &Ctx, _envelope: &PushTask) -> Result<(), FlareError> {
            Err(ErrorBuilder::new(self.0, "provider failed").build_error())
        }
    }

    /// 每次投递按应用、通道与结果计一次 `push.attempts`；结果与用例的重投/死信划分一致。
    #[tokio::test]
    async fn every_delivery_attempt_is_counted_by_provider_and_result() {
        let usage = UsageRecorder::unpublished("push-worker-test");
        let delivered =
            UsageCountedExecutor::wrap(Arc::new(RecordingExecutor), "apns", usage.clone());
        let retryable = UsageCountedExecutor::wrap(
            Arc::new(FailingExecutor(ErrorCode::ServiceUnavailable)),
            "apns",
            usage.clone(),
        );
        let failed = UsageCountedExecutor::wrap(
            Arc::new(FailingExecutor(ErrorCode::InvalidParameter)),
            "fcm",
            usage.clone(),
        );
        let envelope = PushTask {
            user_id: "user-1".to_string(),
            app_id: "app-a".to_string(),
            payload_kind: PushTaskPayloadKind::Message,
            device_id: "device-1".to_string(),
            disposition: PushDisposition::Loud,
            ..Default::default()
        };
        let ctx: Ctx = Arc::new(Context::root().with_app_id("app-a"));
        delivered.deliver(&ctx, &envelope).await.unwrap();
        delivered.deliver(&ctx, &envelope).await.unwrap();
        assert!(
            retryable
                .deliver(&ctx, &envelope)
                .await
                .unwrap_err()
                .is_retryable()
        );
        assert!(failed.deliver(&ctx, &envelope).await.is_err());

        let attempts: Vec<_> = usage
            .live()
            .into_iter()
            .map(|reading| {
                assert_eq!(
                    (reading.app.as_str(), reading.meter),
                    ("app-a", "push.attempts")
                );
                (reading.dims[0].1, reading.dims[1].1, reading.value)
            })
            .collect();
        assert_eq!(
            attempts,
            [
                ("apns", "completed", 2),
                ("apns", "retryable", 1),
                ("fcm", "failed", 1)
            ]
        );
    }
}
