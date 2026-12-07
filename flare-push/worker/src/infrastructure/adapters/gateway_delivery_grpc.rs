//! [`GatewayDeliveryPort`] 的实现：把领域投递还原成 Access Gateway 的 wire 请求，经 [`GatewayRouter`] 发出。

use std::sync::Arc;

use async_trait::async_trait;
use flare_im_core_contracts::Ctx;
use flare_im_core_protocol_grpc::access_gateway::{
    ConversationEventsDelivery, ConversationMessagesDelivery, ConversationWatermarkPing,
    DeliverToConversationRequest, PushAckRequest, PushCapabilityRequest, PushCustomRequest,
    PushNotificationRequest, PushOptions,
    deliver_to_conversation_request::Payload as DeliverPayload,
};
use flare_im_core_protocol_grpc_types::common::EventEnvelopeDeliveryMode;
use flare_im_core_service_kit::gateway::{GatewayRouter, GatewayRouterTrait};
use flare_im_server_runtime::error::Result;
use flare_im_server_runtime::{ErrorCode, flare_err};

use crate::domain::aggregate::{
    CapabilityPush, ConversationDelivery, ConversationPayload, DirectPush, DirectPushKind,
    EnvelopeDelivery, GatewayAudience, PushOptionsBlob,
};
use crate::domain::ports::GatewayDeliveryPort;

pub struct GatewayRouterDelivery {
    router: Arc<GatewayRouter>,
}

impl GatewayRouterDelivery {
    pub fn new(router: Arc<GatewayRouter>) -> Self {
        Self { router }
    }
}

fn decode<T: prost::Message + Default>(bytes: &[u8], what: &str) -> Result<T> {
    T::decode(bytes)
        .map_err(|e| flare_err!(ErrorCode::InvalidParameter, format!("decode {what}: {e}")))
}

fn wire_options(options: &PushOptionsBlob) -> Result<Option<PushOptions>> {
    if options.0.is_empty() {
        return Ok(None);
    }
    decode(&options.0, "PushOptions").map(Some)
}

fn wire_delivery_mode(mode: EnvelopeDelivery) -> i32 {
    let mode = match mode {
        EnvelopeDelivery::Unspecified => EventEnvelopeDeliveryMode::Unspecified,
        EnvelopeDelivery::Inline => EventEnvelopeDeliveryMode::Inline,
        EnvelopeDelivery::Ping => EventEnvelopeDeliveryMode::Ping,
        EnvelopeDelivery::PingWithInline => EventEnvelopeDeliveryMode::PingWithInline,
    };
    i32::from(mode)
}

/// 收件人换成这个网关上的那一份，设备过滤写进选项。
fn apply_audience(
    user_ids: &mut Vec<String>,
    options: &mut Option<PushOptions>,
    audience: GatewayAudience,
) {
    *user_ids = audience.user_ids;
    options.get_or_insert_with(Default::default).device_ids = audience.device_ids;
}

fn conversation_request(delivery: ConversationDelivery) -> Result<DeliverToConversationRequest> {
    let payload = match delivery.payload {
        ConversationPayload::Messages(messages) => {
            DeliverPayload::Messages(ConversationMessagesDelivery { messages })
        }
        ConversationPayload::Events {
            events,
            delivery,
            inline_events_truncated,
        } => DeliverPayload::Events(ConversationEventsDelivery {
            events,
            delivery_mode: wire_delivery_mode(delivery),
            inline_events_truncated,
        }),
        ConversationPayload::Ping {
            max_conversation_seq,
            delivery,
            inline_events_truncated,
        } => DeliverPayload::Ping(ConversationWatermarkPing {
            max_conversation_seq,
            delivery_mode: wire_delivery_mode(delivery),
            inline_events_truncated,
        }),
    };
    Ok(DeliverToConversationRequest {
        conversation_id: delivery.conversation_id,
        options: wire_options(&delivery.options)?,
        payload: Some(payload),
    })
}

#[async_trait]
impl GatewayDeliveryPort for GatewayRouterDelivery {
    async fn is_gateway_routable(&self, gateway_id: &str) -> bool {
        self.router.is_gateway_routable(gateway_id).await
    }

    async fn deliver_direct(
        &self,
        gateway_id: &str,
        push: &DirectPush,
        audience: GatewayAudience,
    ) -> Result<()> {
        match push.kind {
            DirectPushKind::Notification => {
                let mut request: PushNotificationRequest =
                    decode(&push.encoded, "PushNotificationRequest")?;
                apply_audience(&mut request.user_ids, &mut request.options, audience);
                self.router
                    .route_push_notification(gateway_id, request)
                    .await?;
            }
            DirectPushKind::Ack => {
                let mut request: PushAckRequest = decode(&push.encoded, "PushAckRequest")?;
                apply_audience(&mut request.user_ids, &mut request.options, audience);
                self.router.route_push_ack(gateway_id, request).await?;
            }
            DirectPushKind::Custom => {
                let mut request: PushCustomRequest = decode(&push.encoded, "PushCustomRequest")?;
                apply_audience(&mut request.user_ids, &mut request.options, audience);
                self.router.route_push_custom(gateway_id, request).await?;
            }
        }
        Ok(())
    }

    async fn deliver_to_conversation(
        &self,
        ctx: &Ctx,
        delivery: ConversationDelivery,
    ) -> Result<()> {
        let request = conversation_request(delivery)?;
        self.router
            .broadcast_deliver_to_conversation(ctx, request)
            .await
    }

    async fn broadcast_capability(&self, ctx: &Ctx, push: CapabilityPush) -> Result<()> {
        let request: PushCapabilityRequest = decode(&push.encoded, "PushCapabilityRequest")?;
        self.router.broadcast_push_capability(ctx, request).await
    }
}

#[cfg(test)]
#[path = "gateway_delivery_grpc_tests.rs"]
mod tests;
