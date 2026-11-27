//! 将 Push gRPC 语义编排为「入队 JetStream」：委托 [`PushEnqueuePort`]。

use flare_im_core_contracts::domain::device_handoff::DeviceHandoff;
use std::sync::Arc;

use flare_im_core_contracts::Ctx;
use flare_im_server_runtime::error::Result;
use tracing::instrument;

use crate::domain::model::PushSubmission;
use crate::domain::ports::PushEnqueuePort;

#[derive(Clone)]
pub struct PushProxyCommandHandler {
    publisher: Arc<dyn PushEnqueuePort>,
}

impl PushProxyCommandHandler {
    pub fn new(publisher: Arc<dyn PushEnqueuePort>) -> Self {
        Self { publisher }
    }

    #[instrument(skip(self, ctx, push), fields(kind = ?push.kind, user_count = push.user_count))]
    pub async fn enqueue_push(&self, ctx: &Ctx, push: &PushSubmission) -> Result<()> {
        self.publisher.publish_push(ctx, push).await
    }

    #[instrument(skip(self, ctx, handoff), fields(pending = handoff.pending.len()))]
    pub async fn enqueue_device_handoff(&self, ctx: &Ctx, handoff: &DeviceHandoff) -> Result<()> {
        self.publisher.publish_device_handoff(ctx, handoff).await
    }
}
