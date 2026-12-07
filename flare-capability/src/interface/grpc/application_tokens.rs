use std::sync::Arc;

use flare_im_core_protocol_grpc::auth_revoke::RevokeIdentitySessionsRequest;
use flare_im_core_protocol_grpc::control::{
    ApplicationTokenRevocation, ApplicationTokenSnapshot, ApplicationTokenSnapshotRequest,
    ApplicationVerificationKey, GatewayCredentialVersion, GatewayCredentialWatchRequest,
    IssueApplicationTokenRequest, IssuedApplicationToken, ProjectionAck,
    RefreshApplicationTokenRequest, RegisterApplicationVerificationKeyRequest,
    RetireApplicationVerificationKeyRequest, RevokeApplicationTokensRequest,
    RevokeApplicationTokensResponse, RevokedUserTokens,
    application_token_material_service_server::ApplicationTokenMaterialService,
    application_token_projection_service_server::ApplicationTokenProjectionService,
    application_token_revocation::Target,
    application_token_service_server::ApplicationTokenService,
};
use flare_im_core_service_kit::control_auth::{
    APPLICATION_TOKEN_MATERIAL_AUDIENCE, APPLICATION_TOKEN_PUBLISHER_AUDIENCE,
    APPLICATION_TOKEN_SNAPSHOT, APPLICATION_TOKEN_WATCH, ControlTicketVerifier,
    REGISTER_VERIFICATION_KEY, RETIRE_VERIFICATION_KEY, require_control_ticket,
};
use flare_im_server_runtime::error::{ErrorCode, grpc::IntoGrpc};
use tonic::{Request, Response, Status};

use crate::{
    application::commands::application_tokens::{
        ApplicationTokens, ExchangeApplicationToken, IssuedApplicationTokens,
        RecordSessionRevocation,
    },
    application::handlers::command::application_token_material::ApplicationTokenMaterialHandler,
    domain::ports::application_tokens::{Revocation, VerificationKey, VerificationKeyError},
};

pub const SERVICE: &str = "flare.control.v1.ApplicationTokenService";

pub struct ApplicationTokenExchange(pub Arc<ApplicationTokens>);

#[tonic::async_trait]
impl ApplicationTokenService for ApplicationTokenExchange {
    async fn issue(
        &self,
        request: Request<IssueApplicationTokenRequest>,
    ) -> Result<Response<IssuedApplicationToken>, Status> {
        let input = request.into_inner();
        let tokens = self
            .0
            .issue(ExchangeApplicationToken {
                app_id: input.app_id,
                user_id: input.user_id,
                device_id: input.device_id,
                ttl_secs: input.ttl_secs,
                secret: input.app_secret,
            })
            .await
            .into_grpc()?;
        Ok(Response::new(issued(tokens)))
    }

    async fn refresh(
        &self,
        request: Request<RefreshApplicationTokenRequest>,
    ) -> Result<Response<IssuedApplicationToken>, Status> {
        let tokens = self
            .0
            .refresh(&request.into_inner().refresh_token)
            .await
            .into_grpc()?;
        Ok(Response::new(issued(tokens)))
    }

    async fn revoke(
        &self,
        request: Request<RevokeApplicationTokensRequest>,
    ) -> Result<Response<RevokeApplicationTokensResponse>, Status> {
        let input = request.into_inner();
        self.0
            .revoke(&input.app_id, &input.user_id, &input.app_secret)
            .await
            .into_grpc()?;
        Ok(Response::new(RevokeApplicationTokensResponse {
            revoked: true,
            user_id: input.user_id,
        }))
    }
}

fn issued(value: IssuedApplicationTokens) -> IssuedApplicationToken {
    IssuedApplicationToken {
        token: value.token,
        expires_at: value.expires_at,
        user_id: value.session.user_id,
        app_id: value.session.app_id,
        device_id: value.session.device_id,
        refresh_token: value.refresh_token,
        refresh_expires_at: value.refresh_expires_at,
    }
}

#[derive(Clone)]
pub struct ApplicationTokenMaterial {
    pub material: Arc<ApplicationTokenMaterialHandler>,
    pub verifier: Option<ControlTicketVerifier>,
    pub identity_verifier: Option<flare_im_server_runtime::SignedContextVerifier>,
    pub trusted_integrations:
        flare_im_core_service_kit::trusted_integration::TrustedIntegrationPrincipals,
}

impl ApplicationTokenMaterial {
    fn authorize<T>(&self, request: &Request<T>, operation: &str) -> Result<(), Status> {
        let actor = require_control_ticket(
            request,
            self.verifier.as_ref(),
            APPLICATION_TOKEN_MATERIAL_AUDIENCE,
            operation,
        )?;
        if actor.app_id != "*" {
            return Err(Status::permission_denied("deployment scope required"));
        }
        Ok(())
    }
}

#[tonic::async_trait]
impl ApplicationTokenMaterialService for ApplicationTokenMaterial {
    async fn snapshot(
        &self,
        request: Request<ApplicationTokenSnapshotRequest>,
    ) -> Result<Response<ApplicationTokenSnapshot>, Status> {
        self.authorize(&request, APPLICATION_TOKEN_SNAPSHOT)?;
        let material = self.material.material().await.into_grpc()?;
        Ok(Response::new(ApplicationTokenSnapshot {
            version: material.version,
            keys: material
                .keys
                .into_iter()
                .map(|key| ApplicationVerificationKey {
                    app_id: key.app_id,
                    issuer: key.issuer,
                    audience: key.audience,
                    token_use: key.token_use,
                    key_id: key.key_id,
                    ed25519_public_key: key.public_key.to_vec(),
                })
                .collect(),
            revocations: material
                .revoked
                .into_iter()
                .map(revocation)
                .collect::<Result<_, _>>()?,
        }))
    }

    async fn watch(
        &self,
        request: Request<GatewayCredentialWatchRequest>,
    ) -> Result<Response<GatewayCredentialVersion>, Status> {
        self.authorize(&request, APPLICATION_TOKEN_WATCH)?;
        let version = self
            .material
            .watch(request.into_inner().after_version)
            .await
            .into_grpc()?
            .ok_or_else(|| Status::unavailable("application token Watch timed out"))?;
        Ok(Response::new(GatewayCredentialVersion { version }))
    }
}

fn revocation(row: Revocation) -> Result<ApplicationTokenRevocation, Status> {
    let target = match row.kind.as_str() {
        "token" => Target::TokenId(row.subject),
        "session" => Target::SessionId(row.subject),
        "user" => Target::User(RevokedUserTokens {
            user_id: row.subject,
            issued_at_or_before: row.cutoff,
        }),
        "unbound_user" => Target::UnboundUser(RevokedUserTokens {
            user_id: row.subject,
            issued_at_or_before: row.cutoff,
        }),
        _ => return Err(Status::data_loss("unknown application token revocation")),
    };
    Ok(ApplicationTokenRevocation {
        app_id: row.app_id,
        issuer: row.issuer,
        target: Some(target),
    })
}

#[tonic::async_trait]
impl ApplicationTokenProjectionService for ApplicationTokenMaterial {
    async fn register_verification_key(
        &self,
        request: Request<RegisterApplicationVerificationKeyRequest>,
    ) -> Result<Response<ProjectionAck>, Status> {
        let actor = self.publisher(&request, REGISTER_VERIFICATION_KEY)?;
        let input = request
            .into_inner()
            .key
            .ok_or_else(|| Status::invalid_argument("verification key required"))?;
        actor.require_app(&input.app_id)?;
        validate_key_ref(&input.issuer, &input.key_id)?;
        if !is_label(&input.audience) || !is_label(&input.token_use) {
            return Err(Status::invalid_argument(
                "invalid token audience or purpose",
            ));
        }
        let public_key =
            VerificationKey::ed25519_public_key(input.ed25519_public_key).map_err(|error| {
                match error {
                    VerificationKeyError::Invalid => {
                        Status::invalid_argument("invalid Ed25519 verification key")
                    }
                    VerificationKeyError::Weak => {
                        Status::invalid_argument("weak Ed25519 verification key")
                    }
                }
            })?;
        let version = self
            .material
            .register_key(&VerificationKey {
                app_id: input.app_id,
                issuer: input.issuer,
                key_id: input.key_id,
                audience: input.audience,
                token_use: input.token_use,
                public_key,
            })
            .await
            .map_err(|error| {
                if error.code() == Some(ErrorCode::HttpConflict) {
                    Status::already_exists("verification key already registered or retired")
                } else {
                    Status::from(error)
                }
            })?;
        Ok(projection_ack(version))
    }

    async fn retire_verification_key(
        &self,
        request: Request<RetireApplicationVerificationKeyRequest>,
    ) -> Result<Response<ProjectionAck>, Status> {
        let actor = self.publisher(&request, RETIRE_VERIFICATION_KEY)?;
        let input = request.into_inner();
        actor.require_app(&input.app_id)?;
        validate_key_ref(&input.issuer, &input.key_id)?;
        let version = self
            .material
            .retire_key(&input.app_id, &input.issuer, &input.key_id)
            .await
            .into_grpc()?;
        Ok(projection_ack(version))
    }

    async fn record_session_revocation(
        &self,
        request: Request<RevokeIdentitySessionsRequest>,
    ) -> Result<Response<ProjectionAck>, Status> {
        use flare_im_server_runtime::grpc::middleware::signed_context::{
            VerifiedContext, verify_signed_context_metadata,
        };
        let verifier = self
            .identity_verifier
            .as_ref()
            .ok_or_else(|| Status::unavailable("identity revocation verifier not configured"))?;
        let ctx = verify_signed_context_metadata(request.metadata(), verifier)?;
        let claims = ctx
            .get_data::<VerifiedContext>()
            .and_then(VerifiedContext::claims)
            .ok_or_else(|| Status::unauthenticated("identity revocation context required"))?;
        let input = request.get_ref();
        flare_im_core_service_kit::identity_revocation::validate_identity_revocation(
            &self.trusted_integrations,
            claims,
            input,
        )?;
        let version = self
            .material
            .record_session_revocation(&RecordSessionRevocation {
                app_id: claims.app_id.clone(),
                user_id: input.user_id.clone(),
                session_ids: input.session_ids.clone(),
                cutoff_ms: input.cutoff_ms,
            })
            .await
            .into_grpc()?;
        Ok(projection_ack(version))
    }
}

impl ApplicationTokenMaterial {
    fn publisher<T>(
        &self,
        request: &Request<T>,
        operation: &str,
    ) -> Result<flare_im_core_service_kit::control_auth::VerifiedControlActor, Status> {
        require_control_ticket(
            request,
            self.verifier.as_ref(),
            APPLICATION_TOKEN_PUBLISHER_AUDIENCE,
            operation,
        )
    }
}

fn projection_ack(current_version: u64) -> Response<ProjectionAck> {
    Response::new(ProjectionAck {
        accepted: true,
        current_version,
    })
}

fn validate_key_ref(issuer: &str, key_id: &str) -> Result<(), Status> {
    if is_label(issuer) && flare_im_server_runtime::auth::valid_kid(key_id) {
        return Ok(());
    }
    Err(Status::invalid_argument(
        "invalid verification key issuer or id",
    ))
}

fn is_label(value: &str) -> bool {
    !value.is_empty() && value.len() <= 128 && value.bytes().all(|byte| byte.is_ascii_graphic())
}
