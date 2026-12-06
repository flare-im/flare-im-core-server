//! Delivers a trusted integration's wake-up on the `im.realtime.deliver` push path, in batches
//! the push capability accepts.

use std::sync::Arc;

use crate::application::commands::realtime::{
    DeliverRealtime, MAX_WAKE_RECIPIENTS, RealtimeAudience,
};
use crate::domain::aggregate::capability::CapabilityError;
use crate::domain::ports::realtime_delivery::{
    ConversationAudience, RealtimePacket, RealtimePacketDelivery,
};

/// `PushCapability` takes at most this many users per call.
const PUSH_BATCH: usize = 32;

pub struct RealtimeDelivered {
    pub delivery_id: String,
    pub recipient_count: usize,
}

#[derive(Debug)]
pub enum RealtimeFailure {
    /// No push path is configured.
    DeliveryMissing,
    /// No conversation reader is configured.
    AudienceMissing,
    /// The conversation has more members than one wake-up may reach.
    TooManyMembers,
    Capability(CapabilityError),
}

pub struct RealtimeDeliveryHandler {
    delivery: Option<Arc<dyn RealtimePacketDelivery>>,
    audience: Option<Arc<dyn ConversationAudience>>,
}

impl RealtimeDeliveryHandler {
    pub fn new(
        delivery: Option<Arc<dyn RealtimePacketDelivery>>,
        audience: Option<Arc<dyn ConversationAudience>>,
    ) -> Self {
        Self { delivery, audience }
    }

    pub async fn deliver(
        &self,
        command: DeliverRealtime,
    ) -> Result<RealtimeDelivered, RealtimeFailure> {
        let delivery = self
            .delivery
            .as_ref()
            .ok_or(RealtimeFailure::DeliveryMissing)?;
        let (conversation_id, user_ids) = match command.audience {
            RealtimeAudience::Users(users) => (String::new(), users),
            RealtimeAudience::Conversation(conversation_id) => {
                let audience = self
                    .audience
                    .as_ref()
                    .ok_or(RealtimeFailure::AudienceMissing)?;
                let members = audience
                    .active_members(
                        &command.app_id,
                        &conversation_id,
                        &command.request_id,
                        MAX_WAKE_RECIPIENTS,
                    )
                    .await
                    .map_err(RealtimeFailure::Capability)?
                    .ok_or(RealtimeFailure::TooManyMembers)?;
                (conversation_id, members)
            }
        };
        let delivery_id = uuid::Uuid::new_v4().to_string();
        let expires_at_ms = chrono::Utc::now().timestamp_millis() + i64::from(command.ttl_ms);
        // At most once: a failed batch is reported, the batches before it stay delivered.
        for batch in user_ids.chunks(PUSH_BATCH) {
            delivery
                .deliver(&RealtimePacket {
                    app_id: command.app_id.clone(),
                    request_id: command.request_id.clone(),
                    plugin_id: command.namespace.clone(),
                    conversation_id: conversation_id.clone(),
                    user_ids: batch.to_vec(),
                    packet_type: command.packet_type.clone(),
                    payload_json: command.payload.clone(),
                    delivery_id: delivery_id.clone(),
                    expires_at_ms,
                })
                .await
                .map_err(RealtimeFailure::Capability)?;
        }
        Ok(RealtimeDelivered {
            delivery_id,
            recipient_count: user_ids.len(),
        })
    }
}
