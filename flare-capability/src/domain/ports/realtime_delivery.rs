//! Port of the host capability `im.realtime.deliver`: a plugin's non-durable packet to the online
//! connections of members of one conversation, and of `RealtimeService.Deliver`, a trusted
//! integration's wake-up. Core checks who may send and to whom; this port only hands the packet to
//! the push path (online only, never stored, never pushed offline).
use crate::domain::aggregate::capability::Result;

/// One accepted delivery, after its credential, conversation and recipients were checked.
#[derive(Debug, Clone, PartialEq)]
pub struct RealtimePacket {
    pub tenant_id: String,
    /// The bridge request id: the delivery is traced under it.
    pub request_id: String,
    /// The plugin id, or the namespace of an integration wake-up (`CapabilityPacket.capability_id`).
    pub plugin_id: String,
    /// Empty for a wake-up addressed to users.
    pub conversation_id: String,
    /// The recipients, in request order; at most 32 per delivery (`PushCapability`).
    pub user_ids: Vec<String>,
    pub packet_type: String,
    /// The UTF-8 JSON bytes of the plugin's payload object, or an integration's opaque payload.
    pub payload_json: Vec<u8>,
    pub delivery_id: String,
    /// Core's receive time plus the requested TTL (Unix epoch milliseconds).
    pub expires_at_ms: i64,
}

#[async_trait::async_trait]
pub trait RealtimePacketDelivery: Send + Sync {
    /// Hand the packet to the online push path. At most once: a failure is reported, never retried.
    async fn deliver(&self, packet: &RealtimePacket) -> Result<()>;
}

/// The active members of a conversation, for a business wake-up addressed to a conversation.
#[async_trait::async_trait]
pub trait ConversationAudience: Send + Sync {
    /// Members who have not left, read as Capability itself in `tenant_id`; `None` when there are
    /// more than `limit` (the caller refuses rather than wake part of them).
    async fn active_members(
        &self,
        tenant_id: &str,
        conversation_id: &str,
        request_id: &str,
        limit: usize,
    ) -> Result<Option<Vec<String>>>;
}
