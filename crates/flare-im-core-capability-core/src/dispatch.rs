//! Capability dispatch command and result DTOs.

use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Deserialize)]
pub struct CapabilityDispatchCommand {
    pub capability_id: String,
    pub app_id: Option<String>,
    pub user_id: Option<String>,
    pub conversation_id: Option<String>,
    pub payload: Option<Value>,
    pub request_id: Option<String>,
    /// The stored message a plugin card action or detail came from (its server message id). Core
    /// accepts a call naming a card's entity only from the card bound to that entity.
    #[serde(default)]
    pub message_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CapabilityDispatchResult {
    pub request_id: String,
    pub success: bool,
    pub plugin_id: String,
    pub capability_id: String,
    pub data: Value,
    pub error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub plugin_rejection: Option<PluginRejection>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PluginRejection {
    pub code: String,
    pub status: u16,
    pub retryable: bool,
}

impl CapabilityDispatchResult {
    pub fn ok(
        request_id: impl Into<String>,
        plugin_id: impl Into<String>,
        capability_id: impl Into<String>,
        data: Value,
    ) -> Self {
        Self {
            request_id: request_id.into(),
            success: true,
            plugin_id: plugin_id.into(),
            capability_id: capability_id.into(),
            data,
            error: None,
            plugin_rejection: None,
        }
    }

    pub fn fail(
        request_id: impl Into<String>,
        plugin_id: impl Into<String>,
        capability_id: impl Into<String>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            request_id: request_id.into(),
            success: false,
            plugin_id: plugin_id.into(),
            capability_id: capability_id.into(),
            data: Value::Null,
            error: Some(message.into()),
            plugin_rejection: None,
        }
    }
}
