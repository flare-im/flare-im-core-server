//! 将 Push gRPC 语义编排为「入队 JetStream」：委托 [`PushEnqueuePort`]。

use flare_im_core_contracts::domain::device_handoff::DeviceHandoff;
use std::sync::Arc;

use flare_grpc_proto::push::{
    PushCapabilityRequest, PushCustomRequest, PushMessageRequest, PushNotificationRequest,
};
use flare_im_core_contracts::Ctx;
use flare_im_server_runtime::error::Result;
use tracing::instrument;

use crate::domain::ports::PushEnqueuePort;

#[derive(Clone)]
pub struct PushProxyCommandHandler {
    publisher: Arc<dyn PushEnqueuePort>,
}

impl PushProxyCommandHandler {
    pub fn new(publisher: Arc<dyn PushEnqueuePort>) -> Self {
        Self { publisher }
    }

    #[instrument(skip(self, ctx, req), fields(user_count = req.user_ids.len()))]
    pub async fn enqueue_push_message(&self, ctx: &Ctx, req: &PushMessageRequest) -> Result<()> {
        self.publisher.publish_push_message(ctx, req).await
    }

    #[instrument(skip(self, ctx, req), fields(user_count = req.user_ids.len()))]
    pub async fn enqueue_push_notification(
        &self,
        ctx: &Ctx,
        req: &PushNotificationRequest,
    ) -> Result<()> {
        self.publisher.publish_push_notification(ctx, req).await
    }

    #[instrument(skip(self, ctx, req), fields(user_count = req.user_ids.len()))]
    pub async fn enqueue_push_custom(&self, ctx: &Ctx, req: &PushCustomRequest) -> Result<()> {
        self.publisher.publish_push_custom(ctx, req).await
    }

    #[instrument(skip(self, ctx, req), fields(user_count = req.user_ids.len()))]
    pub async fn enqueue_push_capability(
        &self,
        ctx: &Ctx,
        req: &PushCapabilityRequest,
    ) -> Result<()> {
        self.publisher.publish_push_capability(ctx, req).await
    }

    #[instrument(skip(self, ctx, handoff), fields(pending = handoff.pending.len()))]
    pub async fn enqueue_device_handoff(&self, ctx: &Ctx, handoff: &DeviceHandoff) -> Result<()> {
        self.publisher.publish_device_handoff(ctx, handoff).await
    }
}
