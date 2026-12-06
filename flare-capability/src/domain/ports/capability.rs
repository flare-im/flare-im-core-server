//! Domain facade for capability extension ports.

use std::time::Duration;

use crate::domain::aggregate::JsonDocument;
use crate::domain::aggregate::capability::Result;

pub use flare_im_core_capability_core::{
    CapabilityDispatchRoute, CapabilityPolicyBackend, RecipientResolver,
};

/// One `ExtensionPluginService.Call` with a signed ticket (user, staff or platform system).
pub struct PluginCall<'a> {
    pub grpc_authority: &'a str,
    pub plugin_id: &'a str,
    pub operation: &'a str,
    pub app_id: &'a str,
    /// The invoking user (metadata only; the ticket is the identity). `None` for staff and
    /// system calls.
    pub user_id: Option<&'a str>,
    pub request_id: &'a str,
    pub trace_id: &'a str,
    pub payload: JsonDocument,
    pub ticket: &'a str,
    pub reauthentication_proof: Option<&'a str>,
}

/// How a plugin endpoint answered one call it received.
#[derive(Debug, Clone, PartialEq)]
pub enum PluginReply {
    /// The plugin ran the command (`ok: true`) and answered this payload.
    Completed(JsonDocument),
    /// The plugin ran the command and refused it with its own code (`ok: false`); the message is
    /// the plugin's text as written.
    Rejected {
        error_code: String,
        error_message: String,
    },
    /// The plugin, or its host before running the command, refused definitely: the command did
    /// not run. `reason` is the refusal's machine reason (may be empty).
    Refused {
        refusal: PluginRefusal,
        reason: String,
    },
}

/// The definite refusals a plugin endpoint answers. Anything else (not ready, deadline, internal,
/// unknown) leaves the outcome open and is an error of the call, not a refusal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PluginRefusal {
    InvalidArgument,
    FailedPrecondition,
    NotFound,
    AlreadyExists,
    /// The host refused the ticket: it does not match the call.
    PermissionDenied,
    /// The host refused the ticket: it does not verify, or the header is missing or repeated.
    Unauthenticated,
    Unimplemented,
}

/// Calls a plugin endpoint once. Errors: `Timeout` when the call did not finish or the endpoint
/// is not ready (the outcome stays open), `PolicyDenied` when the credential cannot be sent,
/// `System` for transport failures and identity mismatches.
#[async_trait::async_trait]
pub trait PluginInvocationPort: Send + Sync {
    async fn invoke(&self, call: &PluginCall<'_>, timeout: Duration) -> Result<PluginReply>;
}

/// One plugin event delivery: an `ExtensionPluginService.Call` carrying the serialized event and
/// the event ticket. `body` is exactly the bytes the ticket's request digest covers.
pub struct PluginEventDelivery<'a> {
    pub grpc_authority: &'a str,
    pub operation: &'a str,
    pub event_id: &'a str,
    pub body: Vec<u8>,
    pub ticket: &'a str,
}

/// Why a plugin event was not acknowledged.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PluginEventDeliveryError {
    /// The ticket cannot be sent as transport metadata.
    InvalidTicket,
    /// The plugin endpoint could not be reached.
    Unavailable,
    /// The call failed in transport or at the plugin.
    CallFailed,
    /// The plugin answered without acknowledging this event id.
    NotAcknowledged,
    /// The delivery did not finish in time.
    Deadline,
}

/// Delivers one event to a subscribed plugin endpoint.
#[async_trait::async_trait]
pub trait PluginEventDeliveryPort: Send + Sync {
    async fn deliver(
        &self,
        delivery: PluginEventDelivery<'_>,
        timeout: Duration,
    ) -> std::result::Result<(), PluginEventDeliveryError>;
}

/// The ordered in-process dispatch routes (composition root registers them).
#[async_trait::async_trait]
pub trait DispatchRouteSource: Send + Sync {
    async fn dispatch_routes(&self) -> Vec<std::sync::Arc<dyn CapabilityDispatchRoute>>;
}

/// Per-app, per-user `Dispatch` admission (abuse guard). `false`: over the quota.
pub trait DispatchAdmission: Send + Sync {
    fn admit(&self, app_id: &str, user_id: &str) -> bool;
}
