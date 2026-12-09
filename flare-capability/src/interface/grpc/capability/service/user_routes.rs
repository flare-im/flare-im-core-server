use super::*;

use flare_im_core_protocol_grpc::{
    capability::{
        CapabilityDescriptor, DispatchUserCapabilityRequest, DispatchUserCapabilityResponse,
        ListCapabilitiesRequest, ListCapabilitiesResponse,
        capability_user_service_server::CapabilityUserService,
    },
    flare::gateway::v1::JsonValue,
};
use flare_im_core_service_kit::plugin_platform::{
    CAPABILITY_OUTCOME_UNKNOWN, PLATFORM_DENIAL_CODES, is_error_code,
};
use flare_im_server_runtime::gateway::errors::GatewayError;
use flare_im_server_runtime::{SignedActorType, VerifiedContext, error::grpc::decode_error_detail};
use tonic::Code;
use tonic::codegen::http::StatusCode;

use crate::{
    application::queries::list_registered_capabilities,
    domain::aggregate::capability::VerifiedDispatchOrigin,
};

#[tonic::async_trait]
impl CapabilityUserService for CapabilityGrpcServer {
    async fn list_capabilities(
        &self,
        request: Request<ListCapabilitiesRequest>,
    ) -> Result<Response<ListCapabilitiesResponse>, Status> {
        flare_im_server_runtime::require_ctx_from_request(&request)?;
        let mut capabilities: Vec<_> = list_registered_capabilities()
            .into_iter()
            .filter(|entry| entry.visibility == "public")
            .map(|entry| CapabilityDescriptor {
                capability_id: entry.capability_id,
                plugin_id: entry.plugin_id,
                version: entry.version,
                scope: entry.scope,
                visibility: entry.visibility,
                permissions: entry.permissions,
                message_types: entry.message_types,
                timeout_ms: entry.timeout_ms,
                description: entry.description,
            })
            .collect();
        capabilities.sort_by(|a, b| a.capability_id.cmp(&b.capability_id));
        Ok(Response::new(ListCapabilitiesResponse { capabilities }))
    }

    async fn dispatch(
        &self,
        request: Request<DispatchUserCapabilityRequest>,
    ) -> Result<Response<DispatchUserCapabilityResponse>, Status> {
        let ctx = flare_im_server_runtime::require_ctx_from_request(&request)?;
        let verified = ctx
            .get_data::<VerifiedContext>()
            .ok_or_else(|| Status::unauthenticated("signed capability context required"))?;
        let claims = verified
            .claims()
            .ok_or_else(|| Status::unauthenticated("signed capability context required"))?;
        let user_token = verified
            .token()
            .ok_or_else(|| Status::unauthenticated("signed capability context required"))?;
        let input = request.into_inner();
        if input.request_id.is_empty()
            || input.request_id.len() > 128
            || !input.request_id.bytes().all(|byte| byte.is_ascii_graphic())
            || input.capability_id.len() > 256
            || input.conversation_id.len() > 256
        {
            return Err(Status::invalid_argument("invalid capability request"));
        }
        let origin = VerifiedDispatchOrigin::new(
            claims.actor_type == SignedActorType::User,
            claims.app_id.clone(),
            claims.actor_id.clone(),
            input.request_id.clone(),
            claims.roles.clone(),
        );
        let payload_json = input
            .payload
            .map(|payload| String::from_utf8(payload.utf8))
            .transpose()
            .map_err(|_| Status::invalid_argument("invalid capability payload"))?
            .unwrap_or_default();
        let output = self
            .dispatch_from_origin(
                origin,
                DispatchCapabilityRequest {
                    app_id: input.expected_app_id,
                    user_id: input.expected_user_id,
                    capability_id: input.capability_id,
                    request_id: input.request_id,
                    conversation_id: input.conversation_id,
                    payload_json,
                    message_id: input.message_id,
                },
                user_token,
            )
            .await
            .map_err(dispatch_failure)?
            .into_inner()
            .result
            .ok_or_else(outcome_unknown)?;
        map_outcome(output).map(Response::new)
    }
}

fn map_outcome(output: ProtoDispatchResult) -> Result<DispatchUserCapabilityResponse, Status> {
    let data: serde_json::Value =
        serde_json::from_str(&output.result_json).map_err(|_| outcome_unknown())?;
    if !output.success
        && let Some(reason) = data
            .get("errorCode")
            .and_then(serde_json::Value::as_str)
            .filter(|reason| is_error_code(reason))
    {
        return Err(GatewayError::rpc_http_status(
            StatusCode::UNPROCESSABLE_ENTITY,
            reason,
            "capability command refused",
        ));
    }
    Ok(DispatchUserCapabilityResponse {
        request_id: output.request_id,
        success: output.success,
        plugin_id: output.plugin_id,
        capability_id: output.capability_id,
        data: Some(JsonValue {
            utf8: output.result_json.into_bytes(),
        }),
        error: (!output.error_message.is_empty()).then_some(output.error_message),
    })
}

fn dispatch_failure(error: Status) -> Status {
    if let Some(detail) = decode_error_detail(&error) {
        if let Some((reason, http)) = PLATFORM_DENIAL_CODES
            .iter()
            .find(|(reason, _)| *reason == detail.reason)
            && let Ok(http) = StatusCode::from_u16(*http)
        {
            return GatewayError::rpc_http_status(http, *reason, "capability command refused");
        }
        let unavailable = flare_im_server_runtime::error::ErrorCode::ServiceUnavailable.as_str();
        if error.code() == Code::Unavailable && detail.reason == unavailable {
            return GatewayError::rpc_status(
                Code::Unavailable,
                unavailable,
                "capability service unavailable",
            );
        }
    }
    match error.code() {
        Code::PermissionDenied | Code::Unauthenticated => GatewayError::rpc_status(
            Code::PermissionDenied,
            "CAPABILITY_DENIED",
            "capability denied",
        ),
        Code::InvalidArgument => GatewayError::rpc_status(
            Code::InvalidArgument,
            "INVALID_CAPABILITY_REQUEST",
            "invalid capability request",
        ),
        Code::ResourceExhausted => GatewayError::rpc_status(
            Code::ResourceExhausted,
            "CAPABILITY_RATE_LIMITED",
            "capability rate limited",
        ),
        _ => outcome_unknown(),
    }
}

fn outcome_unknown() -> Status {
    GatewayError::rpc_status(
        Code::Unavailable,
        CAPABILITY_OUTCOME_UNKNOWN,
        "capability outcome unknown",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dispatch_preserves_confirmed_lapses_and_storage_outages() {
        use flare_im_core_service_kit::plugin_platform::PLUGIN_PROJECTION_LAPSED;
        use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode};

        for reason in [
            PLUGIN_PROJECTION_LAPSED,
            ErrorCode::ServiceUnavailable.as_str(),
        ] {
            let upstream = capability_error_to_status(
                ErrorBuilder::new(ErrorCode::ServiceUnavailable, reason)
                    .build_error()
                    .into(),
            );
            assert_eq!(upstream.code(), Code::Unavailable);
            let detail = decode_error_detail(&upstream).expect("structured capability error");
            assert_eq!(detail.reason, reason);
            assert!(
                ErrorCode::from_u32(detail.code as u32)
                    .unwrap()
                    .is_retryable()
            );

            let status = dispatch_failure(upstream);
            assert_eq!(status.code(), Code::Unavailable);
            let http = GatewayError::from_rpc(status);
            assert_eq!(http.status, StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(http.reason, reason);
        }
    }
}
