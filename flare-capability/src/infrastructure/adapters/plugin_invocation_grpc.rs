//! [`PluginInvocationPort`] over gRPC: one `ExtensionPluginService.Call` with the ticket in
//! `x-flare-plugin-call` (and the staff reauthentication proof when present).

use crate::domain::aggregate::JsonDocument;
use std::collections::HashMap;
use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use flare_im_core_protocol_grpc::capability::GenericRequest;
use flare_im_core_protocol_grpc::capability::extension_plugin_service_client::ExtensionPluginServiceClient;
use serde_json::Value;
use tonic::metadata::{Ascii, MetadataValue};
use tonic::{Code, Request, Status};

use flare_im_server_runtime::error::grpc::decode_error_detail;

use crate::domain::aggregate::capability::{CapabilityError, Result};
use crate::domain::ports::capability::{
    PluginCall, PluginInvocationPort, PluginRefusal, PluginReply,
};
use flare_im_core_service_kit::discovery::PluginChannels;

/// Invokes plugins over gRPC through the process's channel resolver.
pub struct PluginInvocationGrpcAdapter {
    pub channels: std::sync::Arc<PluginChannels>,
}

#[cfg(test)]
impl PluginInvocationGrpcAdapter {
    pub(crate) fn plaintext_loopback_fixture() -> Self {
        Self {
            channels: std::sync::Arc::new(PluginChannels::new(None, true)),
        }
    }
}

#[async_trait::async_trait]
impl PluginInvocationPort for PluginInvocationGrpcAdapter {
    async fn invoke(&self, call: &PluginCall<'_>, timeout: Duration) -> Result<PluginReply> {
        let payload = build_request_payload(&call.payload);
        let channel = self
            .channels
            .resolve(call.grpc_authority)
            .map_err(|error| {
                tracing::warn!(stage = "channel", "plugin invocation transport unavailable");
                CapabilityError::System(error)
            })?;
        let mut client = ExtensionPluginServiceClient::new(channel);

        let mut metadata = HashMap::new();
        metadata.insert("app_id".to_string(), call.app_id.to_string());
        if let Some(user_id) = call.user_id {
            metadata.insert("user_id".to_string(), user_id.to_string());
        }
        if !call.trace_id.is_empty() {
            metadata.insert("trace_id".to_string(), call.trace_id.to_string());
        }
        let mut grpc_req = Request::new(GenericRequest {
            operation: call.operation.to_string(),
            metadata,
            payload: Some(payload),
            request_id: call.request_id.to_string(),
        });
        let mut credential: MetadataValue<Ascii> = call.ticket.parse().map_err(|_| {
            CapabilityError::PolicyDenied("invalid plugin invocation credential".into())
        })?;
        credential.set_sensitive(true);
        grpc_req.metadata_mut().insert(
            flare_im_core_capability_core::plugin::invocation::PLUGIN_CALL_HEADER,
            credential,
        );

        if let Some(proof) = call.reauthentication_proof {
            use flare_im_core_capability_core::plugin::staff_reauth::{
                STAFF_REAUTH_HEADER, valid_staff_reauth_token,
            };
            if call.user_id.is_some() || !valid_staff_reauth_token(proof) {
                return Err(CapabilityError::PolicyDenied(
                    "invalid staff reauthentication transport".into(),
                ));
            }
            let mut value: MetadataValue<Ascii> = proof.parse().map_err(|_| {
                CapabilityError::PolicyDenied("invalid staff reauthentication transport".into())
            })?;
            value.set_sensitive(true);
            grpc_req.metadata_mut().insert(STAFF_REAUTH_HEADER, value);
        }

        let response = match tokio::time::timeout(timeout, client.call(grpc_req))
            .await
            .map_err(|_| {
                CapabilityError::Timeout(format!("plugin call timeout: {}", call.plugin_id))
            })? {
            Ok(response) => response.into_inner(),
            Err(status) => return status_reply(call, status),
        };

        if response.request_id != call.request_id {
            return Err(CapabilityError::System(
                "plugin response request identity mismatch".into(),
            ));
        }
        if !response.ok {
            return Ok(PluginReply::Rejected {
                error_code: response.error_code,
            });
        }
        Ok(PluginReply::Completed(
            decode_response_payload(response.payload).into(),
        ))
    }
}

fn build_request_payload(payload: &JsonDocument) -> prost_types::Any {
    prost_types::Any {
        type_url: "type.googleapis.com/flare.capability.v1.PayloadJson".to_string(),
        value: payload.as_str().as_bytes().to_vec(),
    }
}

fn decode_response_payload(payload: Option<prost_types::Any>) -> Value {
    let Some(any) = payload else {
        return Value::Null;
    };
    match String::from_utf8(any.value.clone()) {
        Ok(text) => serde_json::from_str::<Value>(&text).unwrap_or(Value::String(text)),
        Err(_) => Value::String(STANDARD.encode(any.value)),
    }
}

/// The definite refusals: the plugin, or its host before running the command, answered invalid
/// input, failed precondition, not found, conflict, refused credential or unimplemented.
fn refusal(code: Code) -> Option<PluginRefusal> {
    Some(match code {
        Code::InvalidArgument => PluginRefusal::InvalidArgument,
        Code::FailedPrecondition => PluginRefusal::FailedPrecondition,
        Code::NotFound => PluginRefusal::NotFound,
        Code::AlreadyExists => PluginRefusal::AlreadyExists,
        Code::PermissionDenied => PluginRefusal::PermissionDenied,
        Code::Unauthenticated => PluginRefusal::Unauthenticated,
        Code::Unimplemented => PluginRefusal::Unimplemented,
        _ => return None,
    })
}

/// A gRPC error from the plugin. A definite refusal is [`PluginReply::Refused`] with the reason
/// its `ErrorDetail` carries: the command did not run. A host whose projection is not current yet
/// (or that is draining) answers `Unavailable`: the call did not run and may be retried, an open
/// outcome ([`CapabilityError::Timeout`], `CAPABILITY_OUTCOME_UNKNOWN` to clients), never a plugin
/// rejection. Anything else (deadline, internal, unknown, a response over the size limit) leaves
/// the outcome unknown too.
fn status_reply(call: &PluginCall<'_>, status: Status) -> Result<PluginReply> {
    let code = status.code();
    if let Some(refusal) = refusal(code) {
        let reason = decode_error_detail(&status)
            .map(|detail| detail.reason)
            .unwrap_or_default();
        tracing::debug!(
            plugin_id = call.plugin_id,
            operation = call.operation,
            ?code,
            "plugin refused the call"
        );
        return Ok(PluginReply::Refused { refusal, reason });
    }
    // Fixed categories only: upstream status text may contain credentials or
    // driver details. Preserve the original outcome without logging it.
    let category = match status.message() {
        "plugin projection not current" => "projection",
        "plugin draining" => "draining",
        "plugin outcome unknown" => "plugin_outcome",
        message if message.contains("Service was not ready") => "channel_not_ready",
        _ => "transport_or_upstream",
    };
    tracing::warn!(
        stage = "rpc",
        plugin_id = call.plugin_id,
        operation = call.operation,
        ?code,
        category,
        "plugin invocation transport unavailable"
    );
    match code {
        Code::Unavailable => Err(CapabilityError::Timeout(format!(
            "plugin {} is not ready for this call yet",
            call.plugin_id
        ))),
        _ => Err(CapabilityError::System(format!(
            "plugin {} call failed: {status}",
            call.plugin_id
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn call() -> PluginCall<'static> {
        PluginCall {
            grpc_authority: "http://127.0.0.1:1",
            plugin_id: "example.poll",
            operation: "example.poll.create",
            app_id: "app-a",
            user_id: None,
            request_id: "r1",
            trace_id: "",
            payload: Value::Null.into(),
            ticket: "ticket",
            reauthentication_proof: None,
        }
    }

    /// Every gRPC code keeps the outcome it had before the port: seven definite refusals,
    /// `Unavailable` an open outcome (timeout), the rest a system failure.
    #[test]
    fn every_grpc_code_maps_to_the_same_outcome() {
        let refused = [
            (Code::InvalidArgument, PluginRefusal::InvalidArgument),
            (Code::FailedPrecondition, PluginRefusal::FailedPrecondition),
            (Code::NotFound, PluginRefusal::NotFound),
            (Code::AlreadyExists, PluginRefusal::AlreadyExists),
            (Code::PermissionDenied, PluginRefusal::PermissionDenied),
            (Code::Unauthenticated, PluginRefusal::Unauthenticated),
            (Code::Unimplemented, PluginRefusal::Unimplemented),
        ];
        for (code, expected) in refused {
            assert_eq!(
                status_reply(&call(), Status::new(code, "x")).unwrap(),
                PluginReply::Refused {
                    refusal: expected,
                    reason: String::new()
                },
                "{code:?}"
            );
            // The refusal prints as the gRPC code did (lifecycle notes and logs read it).
            assert_eq!(format!("{expected:?}"), format!("{code:?}"));
        }
        assert!(matches!(
            status_reply(
                &call(),
                Status::unavailable("plugin projection not current")
            ),
            Err(CapabilityError::Timeout(_))
        ));
        for code in [
            Code::Ok,
            Code::Cancelled,
            Code::Unknown,
            Code::DeadlineExceeded,
            Code::ResourceExhausted,
            Code::Aborted,
            Code::OutOfRange,
            Code::Internal,
            Code::DataLoss,
        ] {
            assert!(
                matches!(
                    status_reply(&call(), Status::new(code, "x")),
                    Err(CapabilityError::System(_))
                ),
                "{code:?}"
            );
        }
    }

    /// A refusal carries the `ErrorDetail.reason` of the status.
    #[test]
    fn a_refusal_carries_the_error_detail_reason() {
        use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, grpc::with_code};
        let status = with_code(
            Status::from(
                ErrorBuilder::new(ErrorCode::PermissionDenied, "POLL_CLOSED").build_error(),
            ),
            Code::FailedPrecondition,
        );
        assert_eq!(
            status_reply(&call(), status).unwrap(),
            PluginReply::Refused {
                refusal: PluginRefusal::FailedPrecondition,
                reason: "POLL_CLOSED".into()
            }
        );
    }

    #[test]
    fn response_payloads_decode_as_before() {
        assert_eq!(decode_response_payload(None), Value::Null);
        let any = |value: &[u8]| prost_types::Any {
            type_url: String::new(),
            value: value.to_vec(),
        };
        assert_eq!(
            decode_response_payload(Some(any(br#"{"a":1}"#))),
            serde_json::json!({"a": 1})
        );
        assert_eq!(
            decode_response_payload(Some(any(b"plain"))),
            Value::String("plain".into())
        );
        assert_eq!(
            decode_response_payload(Some(any(&[0xff]))),
            Value::String(STANDARD.encode([0xff]))
        );
    }
}
