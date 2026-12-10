//! `flare.capability.v1.CapabilityService` gRPC 入口：核对签名身份与请求格式，交给应用层的分发与
//! 插件管理用例。
//!
//! Registry workloads use control tickets. Plugin staff calls use verified management contexts.

use std::sync::Arc;

use flare_im_core_capability_core::{CapabilityDispatchResult, dispatch::PluginRejection};
use flare_im_core_contracts::app::normalize_app_id;
use flare_im_core_protocol_grpc::capability::capability_service_server::CapabilityService;
use flare_im_core_protocol_grpc::capability::plugin_invocation_admin_service_server::PluginInvocationAdminService;
use flare_im_core_protocol_grpc::capability::{
    CapabilityDispatchResult as ProtoDispatchResult, DispatchCapabilityRequest,
    DispatchCapabilityResponse, GenericRequest, GenericResponse,
};
use flare_im_core_protocol_grpc::capability::{PluginAdminAnswer, PluginAdminCall};
use flare_im_core_protocol_grpc::flare::gateway::v1::JsonValue;
use flare_im_core_service_kit::staff_context::{VerifiedStaff, require_staff};
use flare_im_server_runtime::SignedContextVerifier;
use flare_im_server_runtime::gateway::errors::GatewayError;
use tonic::codegen::http::StatusCode;
use tonic::{Request, Response, Status};

use super::dispatch_origin::{require_user_binding, verify_dispatch_origin};
use crate::application::commands::capability_dispatch::DispatchCapability;
use crate::application::commands::dispatch_context;
use crate::application::handlers::command::admin_dispatch::{
    AdminCall, AdminPluginRequest, MAX_ADMIN_REQUEST_BYTES,
};
use crate::application::handlers::command::capability_dispatch::{
    CapabilityDispatchHandler, DispatchFailure,
};
use crate::application::handlers::command::plugin_admin::PluginAdminHandler;
use crate::application::handlers::command::plugin_registry::PluginRegistryHandler;
use crate::interface::grpc::shared::grpc_context::capability_error_to_status;

/// Capability 控制面 gRPC：Dispatch、插件管理调用与插件注册表（`Administer`）。
pub struct CapabilityGrpcServer {
    dispatcher: Arc<CapabilityDispatchHandler>,
    plugin_admin: Arc<PluginAdminHandler>,
    /// Dispatch requires cell-signed identity (any component key).
    dispatch_verifier: Option<SignedContextVerifier>,
    /// Staff management RPCs verify the Core management gateway's dedicated key.
    pub(super) staff_verifier: Option<SignedContextVerifier>,
    /// The plugin registry operations of `Administer`; without a database they are refused.
    pub(super) plugin_registry: Option<Arc<PluginRegistryHandler>>,
    /// Verifies the platform worker on those operations, the same assertion as the projection.
    pub(super) control_verifier:
        Option<flare_im_core_service_kit::control_auth::ControlTicketVerifier>,
}

impl CapabilityGrpcServer {
    pub fn new(
        dispatcher: Arc<CapabilityDispatchHandler>,
        plugin_admin: Arc<PluginAdminHandler>,
        dispatch_verifier: Option<SignedContextVerifier>,
        staff_verifier: Option<SignedContextVerifier>,
    ) -> Self {
        Self {
            dispatcher,
            plugin_admin,
            dispatch_verifier,
            staff_verifier,
            plugin_registry: None,
            control_verifier: None,
        }
    }

    async fn administer_plugin(
        &self,
        request: Request<PluginAdminCall>,
        call: AdminCall,
    ) -> Result<Response<PluginAdminAnswer>, Status> {
        let staff = self.plugin_staff(&request)?;
        if call == AdminCall::Dispatch && staff.reason.is_none() {
            return Err(Status::permission_denied("signed audit reason required"));
        }
        let admin = plugin_admin_input(request, call)?;
        let result = self
            .plugin_admin
            .call(&staff, call, admin)
            .await
            .map_err(capability_error_to_status)
            .map_err(user_routes::dispatch_input_failure)?;
        if let Some(rejection) = result.plugin_rejection {
            return Err(plugin_rejection_status(rejection));
        }
        let utf8 = serde_json::to_vec(&result.data)
            .map_err(|_| Status::internal("plugin admin result encoding"))?;
        Ok(Response::new(PluginAdminAnswer {
            app_id: staff.app_id,
            plugin_id: result.plugin_id,
            operation: result.operation,
            request_id: result.request_id,
            success: Some(result.success),
            data: Some(JsonValue { utf8 }),
            error_code: result.error_code,
            error_message: None,
        }))
    }

    fn plugin_staff(&self, request: &Request<PluginAdminCall>) -> Result<VerifiedStaff, Status> {
        let verifier = self
            .staff_verifier
            .as_ref()
            .ok_or_else(|| Status::unauthenticated("staff context verifier not configured"))?
            .clone()
            .require_staff_kid([flare_im_server_runtime::auth::kid::ADMIN_GATEWAY]);
        let input = request.get_ref();
        let code = flare_im_core_capability_core::plugin::invocation::plugin_permission(
            &input.plugin_id,
            &input.permission,
        )
        .ok_or_else(|| Status::invalid_argument("invalid plugin permission target"))?;
        require_staff(request, &verifier, &code)
    }
}

fn plugin_admin_input(
    request: Request<PluginAdminCall>,
    mode: AdminCall,
) -> Result<AdminPluginRequest, Status> {
    let key = if mode == AdminCall::Dispatch {
        let mut keys = request.metadata().get_all("idempotency-key").iter();
        let (Some(key), None) = (keys.next(), keys.next()) else {
            return Err(Status::invalid_argument("one idempotency key is required"));
        };
        Some(
            key.to_str()
                .map_err(|_| Status::invalid_argument("invalid idempotency key"))?
                .to_owned(),
        )
    } else {
        None
    };
    let payload = request.into_inner();
    let input = payload
        .input
        .map(|input| {
            if input.utf8.len() > MAX_ADMIN_REQUEST_BYTES {
                return Err(user_routes::dispatch_input_failure(input_too_large_status()));
            }
            serde_json::from_slice(&input.utf8)
                .map_err(|_| Status::invalid_argument("invalid plugin admin input"))
        })
        .transpose()?
        .filter(|value: &serde_json::Value| !value.is_null())
        .unwrap_or_else(|| serde_json::json!({}));
    let request = AdminPluginRequest {
        plugin_id: payload.plugin_id,
        operation: payload.operation.trim().to_owned(),
        input,
        idempotency_key: key,
    };
    request.validate().map_err(Status::invalid_argument)?;
    Ok(request)
}

#[tonic::async_trait]
impl PluginInvocationAdminService for CapabilityGrpcServer {
    async fn query(
        &self,
        request: Request<PluginAdminCall>,
    ) -> Result<Response<PluginAdminAnswer>, Status> {
        self.administer_plugin(request, AdminCall::Query).await
    }

    async fn dispatch(
        &self,
        request: Request<PluginAdminCall>,
    ) -> Result<Response<PluginAdminAnswer>, Status> {
        self.administer_plugin(request, AdminCall::Dispatch).await
    }
}

fn require_canonical_dispatch_app_id(app_id: &str) -> Result<String, Status> {
    let normalized = normalize_app_id(app_id);
    if normalized != app_id {
        return Err(Status::invalid_argument("app_id must be canonical"));
    }
    Ok(normalized)
}

fn dispatch_failure_status(failure: DispatchFailure) -> Status {
    match failure {
        DispatchFailure::PayloadTooLarge => input_too_large_status(),
        DispatchFailure::InvalidPayload(error) => {
            Status::invalid_argument(format!("payload_json: {error}"))
        }
        DispatchFailure::Deadline(timeout) => {
            Status::deadline_exceeded(format!("capability dispatch exceeded timeout {timeout:?}"))
        }
        DispatchFailure::Capability(error) => capability_error_to_status(error),
    }
}

impl CapabilityGrpcServer {
    pub(crate) fn gateway_verifier(&self) -> SignedContextVerifier {
        self.dispatch_verifier.clone().unwrap_or_else(|| {
            SignedContextVerifier::from_key_set(flare_im_server_runtime::KeySet::empty())
        })
    }

    async fn dispatch_from_origin(
        &self,
        origin: crate::domain::aggregate::capability::VerifiedDispatchOrigin,
        r: DispatchCapabilityRequest,
        user_token: &str,
    ) -> Result<CapabilityDispatchResult, Status> {
        // Bind the body before policy lookup or plugin routing; normalization or
        // defaults must not turn a caller-supplied app/user into signed identity.
        require_user_binding(&origin, &r.app_id, &r.user_id, &r.request_id)?;
        let app_id = require_canonical_dispatch_app_id(&r.app_id)?;
        let ctx = Arc::new(dispatch_context(origin).insert_data(
            crate::application::commands::DispatchUserToken(user_token.to_owned()),
        ));

        if r.capability_id.is_empty() {
            return Err(Status::invalid_argument("capability_id required"));
        }
        if r.message_id.len() > 256 || r.message_id.chars().any(char::is_control) {
            return Err(Status::invalid_argument("invalid message_id"));
        }
        tracing::trace!(
            capability_id = %r.capability_id,
            app_id = %app_id,
            "capability.dispatch"
        );
        self.dispatcher
            .dispatch(
                &ctx,
                DispatchCapability {
                    capability_id: r.capability_id,
                    app_id,
                    user_id: (!r.user_id.is_empty()).then_some(r.user_id),
                    conversation_id: (!r.conversation_id.is_empty()).then_some(r.conversation_id),
                    request_id: (!r.request_id.is_empty()).then_some(r.request_id),
                    message_id: (!r.message_id.is_empty()).then_some(r.message_id),
                    payload_json: r.payload_json,
                },
            )
            .await
            .map_err(dispatch_failure_status)
    }
}

fn input_too_large_status() -> Status {
    capability_error_to_status(
        crate::domain::aggregate::capability::CapabilityError::plugin(
            flare_im_core_service_kit::plugin_platform::CAPABILITY_INPUT_TOO_LARGE,
            "capability input too large",
        ),
    )
}

fn plugin_rejection_status(rejection: PluginRejection) -> Status {
    let status = StatusCode::from_u16(rejection.status).unwrap_or(StatusCode::UNPROCESSABLE_ENTITY);
    GatewayError::rpc_http_status_with_retry(status, rejection.code, "", Some(rejection.retryable))
}

mod user_routes;

#[tonic::async_trait]
impl CapabilityService for CapabilityGrpcServer {
    async fn dispatch(
        &self,
        request: Request<DispatchCapabilityRequest>,
    ) -> Result<Response<DispatchCapabilityResponse>, Status> {
        let verifier = self.dispatch_verifier.as_ref().ok_or_else(|| {
            Status::unauthenticated("signed dispatch context verifier not configured")
        })?;
        let (origin, token) = verify_dispatch_origin(request.metadata(), verifier)?;
        let token = token.to_owned();
        let out = self
            .dispatch_from_origin(origin, request.into_inner(), &token)
            .await?;
        let result = ProtoDispatchResult {
            request_id: out.request_id,
            success: out.success,
            plugin_id: out.plugin_id,
            capability_id: out.capability_id,
            result_json: out.data.to_string(),
            error_message: out.error.unwrap_or_default(),
        };
        Ok(Response::new(DispatchCapabilityResponse {
            result: Some(result),
        }))
    }

    async fn administer(
        &self,
        request: Request<GenericRequest>,
    ) -> Result<Response<GenericResponse>, Status> {
        let operation = request.get_ref().operation.as_str();
        if let Some(spec) = super::plugin_registry::spec_of(operation) {
            return self.administer_registry(request, spec).await;
        }
        Err(Status::unimplemented("unknown registry operation"))
    }
}

#[cfg(test)]
#[path = "plugin_admin_reauth_tests.rs"]
mod plugin_admin_reauth_tests;

#[cfg(test)]
mod dispatch_identity_tests {
    use super::require_canonical_dispatch_app_id;

    #[test]
    fn dispatch_rejects_app_aliases_that_would_change_signed_identity() {
        assert_eq!(require_canonical_dispatch_app_id("0").unwrap(), "0");
        assert_eq!(require_canonical_dispatch_app_id("app-a").unwrap(), "app-a");
        for alias in ["", "default", " app-a", "app-a "] {
            assert!(require_canonical_dispatch_app_id(alias).is_err());
        }
    }
}
