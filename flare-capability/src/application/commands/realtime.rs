//! Command: a trusted integration's non-durable wake-up, already validated at the edge.

/// Who is woken.
pub enum RealtimeAudience {
    /// Distinct user ids, at most [`MAX_WAKE_RECIPIENTS`].
    Users(Vec<String>),
    /// The active members of one conversation, at most [`MAX_WAKE_RECIPIENTS`].
    Conversation(String),
}

/// Largest audience of one wake-up, users or conversation members.
pub const MAX_WAKE_RECIPIENTS: usize = 1000;

pub struct DeliverRealtime {
    /// The signed app.
    pub app_id: String,
    /// The signed request id.
    pub request_id: String,
    pub namespace: String,
    pub packet_type: String,
    pub payload: Vec<u8>,
    pub ttl_ms: u32,
    pub audience: RealtimeAudience,
}
