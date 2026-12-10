use std::time::Duration;

use flare_im_core_capability_core::{dispatch::PluginRejection, plugin::PluginManifest};
use flare_im_core_service_kit::plugin_platform::PLUGIN_REJECTED;

use crate::domain::aggregate::capability::{CapabilityDispatchResult, Result};
use crate::domain::ports::capability::{
    PluginCall, PluginInvocationPort, PluginRefusal, PluginReply,
};

pub(in crate::application::handlers::command) async fn call_plugin(
    invocation: &dyn PluginInvocationPort,
    call: PluginCall<'_>,
    manifest: &PluginManifest,
    timeout: Duration,
) -> Result<CapabilityDispatchResult> {
    let reply = invocation.invoke(&call, timeout).await?;
    Ok(match plugin_answer(&call, manifest, reply) {
        PluginAnswer::Answered(result) => result,
        PluginAnswer::Refused { reason, .. } => rejection(&call, manifest, &reason),
    })
}

/// How a plugin endpoint answered one call.
#[derive(Debug)]
pub(in crate::application::handlers::command) enum PluginAnswer {
    /// The plugin ran the command: a result, or its own refusal (`ok: false`, `success: false`).
    Answered(CapabilityDispatchResult),
    /// The plugin, or its host before running the command, refused definitely (invalid input,
    /// failed precondition, not found, conflict, refused credential, unimplemented). `reason` is
    /// the refusal's machine reason (may be empty). A host refuses the ticket itself with
    /// `Unauthenticated` (it does not verify under the deployment's keys, or the header is missing
    /// or repeated) or `PermissionDenied` (it does not match the call): the command never ran. A
    /// host whose projection is not current answers not ready instead, which is not a refusal
    /// (the outcome stays open and is retried).
    Refused { code: PluginRefusal, reason: String },
}

impl PluginAnswer {
    /// A refusal of the host's ticket checks rather than of the plugin's business rules: the
    /// command never ran.
    pub(in crate::application::handlers::command) fn is_credential_refusal(&self) -> bool {
        matches!(
            self,
            Self::Refused {
                code: PluginRefusal::Unauthenticated | PluginRefusal::PermissionDenied,
                ..
            }
        )
    }
}

pub(in crate::application::handlers::command) fn plugin_answer(
    call: &PluginCall<'_>,
    manifest: &PluginManifest,
    reply: PluginReply,
) -> PluginAnswer {
    match reply {
        PluginReply::Completed(data) => PluginAnswer::Answered(CapabilityDispatchResult::ok(
            call.request_id,
            call.plugin_id,
            call.operation,
            data.value(),
        )),
        PluginReply::Rejected { error_code } => {
            PluginAnswer::Answered(rejection(call, manifest, &error_code))
        }
        PluginReply::Refused { refusal, reason } => PluginAnswer::Refused {
            code: refusal,
            reason,
        },
    }
}

fn rejection(
    call: &PluginCall<'_>,
    manifest: &PluginManifest,
    error_code: &str,
) -> CapabilityDispatchResult {
    let plugin_rejection = manifest
        .errors
        .iter()
        .find(|error| error.code == error_code)
        .map(|error| PluginRejection {
            code: error.code.clone(),
            status: error.status,
            retryable: error.retryable,
        });
    let code = plugin_rejection
        .as_ref()
        .map_or(PLUGIN_REJECTED, |error| error.code.as_str());
    let data = serde_json::json!({ "errorCode": code });
    CapabilityDispatchResult {
        request_id: call.request_id.into(),
        plugin_id: call.plugin_id.into(),
        capability_id: call.operation.into(),
        success: false,
        data,
        error: Some("plugin command rejected".into()),
        plugin_rejection,
    }
}
