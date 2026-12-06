//! Query: an app's online connection builds, as the access gateways last reported them.

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppConnectionBuilds {
    /// Canonical app id, already checked against the caller's ticket.
    pub app_id: String,
}
