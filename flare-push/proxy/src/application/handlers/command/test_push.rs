//! 员工测试推送：按应用限频，确认这个用户在本应用里有绑定，入队，再等各设备的厂商结果。

use std::sync::Arc;
use std::time::Duration;

use flare_im_core_contracts::Ctx;
use tokio::time::Instant;

use crate::application::commands::SendTestPush;
use crate::domain::aggregate::test_push::{
    TEST_PUSH_POLL_INTERVAL, TEST_PUSH_WAIT, TestPushError, TestPushOutcome, outcome_from_trace,
    test_push_id,
};
use crate::domain::ports::{
    DeviceBindingDirectory, PushEnqueuePort, PushTraceReader, TestPushRateLimiter,
};
use crate::domain::{PushSubmission, PushSubmissionKind};

pub struct TestPushHandler {
    publisher: Arc<dyn PushEnqueuePort>,
    bindings: Arc<dyn DeviceBindingDirectory>,
    limiter: Arc<dyn TestPushRateLimiter>,
    traces: Arc<dyn PushTraceReader>,
    wait: Duration,
    poll_interval: Duration,
}

impl TestPushHandler {
    pub fn new(
        publisher: Arc<dyn PushEnqueuePort>,
        bindings: Arc<dyn DeviceBindingDirectory>,
        limiter: Arc<dyn TestPushRateLimiter>,
        traces: Arc<dyn PushTraceReader>,
    ) -> Self {
        Self {
            publisher,
            bindings,
            limiter,
            traces,
            wait: TEST_PUSH_WAIT,
            poll_interval: TEST_PUSH_POLL_INTERVAL,
        }
    }

    /// 测试里缩短等待。
    #[cfg(test)]
    pub(crate) fn with_wait(mut self, wait: Duration, poll_interval: Duration) -> Self {
        self.wait = wait;
        self.poll_interval = poll_interval;
        self
    }

    /// 发一次测试推送，最多等 [`TEST_PUSH_WAIT`]；没等到结果的设备让 `pending` 为真。
    pub async fn send(
        &self,
        ctx: &Ctx,
        command: SendTestPush,
    ) -> Result<TestPushOutcome, TestPushError> {
        self.limiter.admit(&command.app_id).await?;
        let devices: Vec<String> = self
            .bindings
            .bound_devices(&command.app_id, &command.user_id)
            .await
            .map_err(|_| TestPushError::Unavailable)?
            .into_iter()
            .map(|device| device.device_id)
            .filter(|device| {
                command
                    .device_id
                    .as_ref()
                    .is_none_or(|wanted| wanted == device)
            })
            .collect();
        if devices.is_empty() {
            return Err(TestPushError::NoBinding);
        }
        let test_id = test_push_id(&command.app_id, &command.idempotency_key);
        let ctx: Ctx = Arc::new(ctx.with_app_id(&command.app_id));
        let submission = PushSubmission {
            kind: PushSubmissionKind::Test,
            task_id: test_id.clone(),
            user_count: 1,
            encoded: command.encoded,
        };
        self.publisher
            .publish_push(&ctx, &submission)
            .await
            .map_err(|_| TestPushError::Unavailable)?;
        let deadline = Instant::now() + self.wait;
        loop {
            // 读失败按还没有结果：推送已经发出去了，不能因此报失败。
            let entries = match self
                .traces
                .trace(&command.app_id, &command.user_id, &test_id)
                .await
            {
                Ok(read) => read.map(|read| read.entries).unwrap_or_default(),
                Err(_) => Vec::new(),
            };
            let outcome = outcome_from_trace(&devices, &entries);
            if !outcome.pending || Instant::now() + self.poll_interval > deadline {
                return Ok(outcome);
            }
            tokio::time::sleep(self.poll_interval).await;
        }
    }
}
