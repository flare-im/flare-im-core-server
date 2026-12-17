//! Validate signed staff identities and attach descriptor-bound contexts to management RPCs.

use crate::push_delivery::{INTERNAL_CTX_PUBLIC_KEY_ENV, INTERNAL_CTX_PUBLIC_KEYS_ENV};
use flare_im_core_contracts::app::normalize_app_id;
use flare_im_core_contracts::domain::app::is_valid_app_id;
pub use flare_im_plugin_sdk_protocol::staff_reauth::STAFF_REAUTH_HEADER;
use flare_im_plugin_sdk_protocol::staff_reauth::valid_staff_reauth_token;
use flare_im_server_runtime::SignedContextVerifier;
use flare_im_server_runtime::auth::{KeySet, SignedContextClaims, kid};
use flare_im_server_runtime::context::{Ctx, keys};
use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, Result};
pub use flare_im_server_runtime::gateway::context::RpcContextLayer;
use flare_im_server_runtime::grpc::middleware::signed_context::verify_signed_context_metadata;
use flare_im_server_runtime::{
    require_staff_permission, require_staff_permission_any, staff_claims,
};
use std::sync::Arc;
use tonic::metadata::MetadataMap;
use tonic::{Request, Status};

/// Load the required internal context keys from a key-set specification or a single Cell key.
pub fn required_internal_context_verifier(
    service: &str,
    keys_spec: Option<&str>,
    single_key: Option<&str>,
) -> Result<SignedContextVerifier> {
    let keys = KeySet::from_sources(keys_spec, single_key)
        .map_err(|error| verifier_configuration_error(service, error))?
        .ok_or_else(|| verifier_configuration_error(service, "neither is set"))?;
    Ok(SignedContextVerifier::from_key_set(keys))
}

pub fn management_rpc_verifier(keys: KeySet) -> SignedContextVerifier {
    let keys = if keys.contains(kid::ADMIN_GATEWAY) {
        keys
    } else {
        KeySet::empty()
    };
    SignedContextVerifier::from_key_set(keys).require_staff_kid([kid::ADMIN_GATEWAY])
}

pub fn management_rpc_layer(
    service: &str,
    verifier: SignedContextVerifier,
) -> Result<flare_im_server_runtime::gateway::context::RpcContextLayer> {
    use flare_im_server_runtime::gateway::routes::{Routes, descriptor_digest};

    let descriptor = flare_im_core_protocol_grpc::FILE_DESCRIPTOR_SET;
    let routes = Routes::load(descriptor, descriptor_digest(descriptor))
        .map_err(|error| {
            ErrorBuilder::new(
                ErrorCode::ConfigurationError,
                format!("invalid management descriptor: {error}"),
            )
            .build_error()
        })?
        .for_services(&[service]);
    Ok(
        flare_im_server_runtime::gateway::context::RpcContextLayer::new(
            &routes,
            verifier,
            4 * 1024 * 1024,
        ),
    )
}

pub fn audit_management_read(staff: &VerifiedStaff, operation: &'static str, target: &str) {
    tracing::info!(
        target: "admin_audit",
        access = "read",
        route = operation,
        actor_id = %staff.actor_id,
        app_id = %staff.app_id,
        request_id = %staff.request_id,
        target = %target.chars().take(128).collect::<String>().escape_debug(),
        audit_reason = %staff.reason.as_deref().unwrap_or_default().escape_debug(),
        "admin sensitive read accepted"
    );
}

/// 员工写操作的审计：字段同 [`audit_management_read`]，`access = "write"`，另记幂等键与结果（只放计数与
/// 状态，不放令牌、凭据或内容）。
pub fn audit_management_write(
    staff: &VerifiedStaff,
    operation: &'static str,
    target: &str,
    idempotency_key: &str,
    outcome: &str,
) {
    tracing::info!(
        target: "admin_audit",
        access = "write",
        route = operation,
        actor_id = %staff.actor_id,
        app_id = %staff.app_id,
        request_id = %staff.request_id,
        target = %target.chars().take(128).collect::<String>().escape_debug(),
        audit_reason = %staff.reason.as_deref().unwrap_or_default().escape_debug(),
        idempotency_key = %idempotency_key.chars().take(128).collect::<String>().escape_debug(),
        outcome = %outcome.chars().take(128).collect::<String>().escape_debug(),
        "admin command completed"
    );
}

pub fn management_staff<T>(
    request: &Request<T>,
    permission: &str,
) -> std::result::Result<VerifiedStaff, Status> {
    let ctx = flare_im_server_runtime::extract_ctx_from_request_opt(request)
        .ok_or_else(|| Status::unauthenticated("verified staff context required"))?;
    let claims = require_staff_permission(&ctx, permission)?.clone();
    if claims.kid != kid::ADMIN_GATEWAY {
        return Err(Status::unauthenticated(
            "management gateway context required",
        ));
    }
    let staff = if claims.app_id.is_empty() && claims.tenant_id.is_none() {
        let scope = flare_im_server_runtime::auth::management::DEPLOYMENT_SCOPE_APP;
        let mut deployment_claims = claims;
        deployment_claims.app_id = scope.to_owned();
        VerifiedStaff::from_verified(&deployment_claims, Arc::new(ctx.with_app_id(scope)))?
    } else {
        VerifiedStaff::from_verified(&claims, ctx)?
    };
    staff.with_reauthentication_metadata(request.metadata())
}

/// Verify the staff permission and require an application instead of deployment scope.
pub fn management_app_staff<T>(
    request: &Request<T>,
    permission: &str,
) -> std::result::Result<VerifiedStaff, Status> {
    let staff = management_staff(request, permission)?;
    if staff.app_id == flare_im_server_runtime::auth::management::DEPLOYMENT_SCOPE_APP {
        return Err(Status::permission_denied("application scope required"));
    }
    Ok(staff)
}

fn verifier_configuration_error(
    service: &str,
    error: impl std::fmt::Display,
) -> flare_im_server_runtime::error::FlareError {
    ErrorBuilder::new(
        ErrorCode::ConfigurationError,
        format!(
            "{service} needs {INTERNAL_CTX_PUBLIC_KEYS_ENV} or {INTERNAL_CTX_PUBLIC_KEY_ENV} to verify the staff context: {error}"
        ),
    )
    .build_error()
}

/// Ephemeral transport credential. Never serialized or added to context metadata/audit.
#[derive(Clone)]
struct StaffReauthenticationProof(Arc<str>);
impl std::fmt::Debug for StaffReauthenticationProof {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("StaffReauthenticationProof(<redacted>)")
    }
}

/// A verified Staff caller of one admin operation. The fields mirror the signed claims; `ctx`
/// is the context the verifier built, carrying the `VerifiedContext` marker (and so the token)
/// for forwarding and for audit effects.
#[derive(Clone)]
pub struct VerifiedStaff {
    pub actor_id: String,
    /// The application (IM app) being administered: never empty, never `*`.
    pub app_id: String,
    /// `None` for platform staff.
    pub tenant_id: Option<String>,
    pub tenant_scope: Option<String>,
    /// The route code the staff gateway matched; equal to the code the operation required.
    pub permission: Option<String>,
    pub request_id: String,
    pub trace_id: Option<String>,
    /// The reason the staff member stated, as the staff gateway signed it (`x-audit-reason`).
    pub reason: Option<String>,
    pub ctx: Ctx,
}

impl std::fmt::Debug for VerifiedStaff {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VerifiedStaff")
            .field("actor_id", &self.actor_id)
            .field("app_id", &self.app_id)
            .field("tenant_id", &self.tenant_id)
            .field("permission", &self.permission)
            .field("request_id", &self.request_id)
            .field("trace_id", &self.trace_id)
            .field("reason", &self.reason)
            .finish()
    }
}

impl VerifiedStaff {
    /// The verified token, for forwarding to the next admin service unchanged.
    pub fn token(&self) -> &str {
        self.ctx
            .get_data::<flare_im_server_runtime::VerifiedContext>()
            .and_then(flare_im_server_runtime::VerifiedContext::token)
            .unwrap_or_default()
    }

    /// The opaque proof carried on this verified Staff transport, never an input field.
    pub fn reauthentication_proof(&self) -> Option<&str> {
        self.ctx
            .get_data::<StaffReauthenticationProof>()
            .map(|value| value.0.as_ref())
    }

    /// Attach at most one bounded header only after authenticating this Staff caller.
    pub fn with_reauthentication_metadata(
        mut self,
        metadata: &MetadataMap,
    ) -> std::result::Result<Self, Status> {
        let mut values = metadata.get_all(STAFF_REAUTH_HEADER).iter();
        if let Some(value) = values.next() {
            let token = value.to_str().map_err(|_| {
                Status::unauthenticated("invalid staff reauthentication credential")
            })?;
            if values.next().is_some() || !valid_staff_reauth_token(token) {
                return Err(Status::unauthenticated(
                    "one bounded staff reauthentication credential required",
                ));
            }
            self.ctx = Arc::new(
                self.ctx
                    .insert_data(StaffReauthenticationProof(Arc::from(token))),
            );
        }
        Ok(self)
    }

    /// Whether the caller is platform staff (no tenant).
    pub fn is_deployment_staff(&self) -> bool {
        self.tenant_id.is_none()
    }

    /// An app-scoped request must name exactly the signed application.
    pub fn require_app(&self, app_id: &str) -> std::result::Result<(), Status> {
        if app_id != self.app_id {
            return Err(Status::permission_denied("staff app mismatch"));
        }
        Ok(())
    }

    /// Builds the staff view of claims a verifier (or the signed context layer) has already
    /// verified as `Staff`; `ctx` is the context that verification produced. Refuses a
    /// platform-scoped (empty) or wildcard application.
    pub fn from_verified(
        claims: &SignedContextClaims,
        ctx: Ctx,
    ) -> std::result::Result<Self, Status> {
        if claims.app_id.is_empty()
            || claims.app_id == "*"
            || !is_valid_app_id(&claims.app_id)
            || normalize_app_id(&claims.app_id) != claims.app_id
        {
            return Err(Status::permission_denied(
                "staff context must name one concrete application",
            ));
        }
        Ok(Self {
            actor_id: claims.actor_id.clone(),
            app_id: claims.app_id.clone(),
            tenant_id: claims.tenant_id.clone(),
            tenant_scope: claims.tenant_scope.clone(),
            permission: claims.permission.clone(),
            request_id: claims.request_id.clone(),
            trace_id: claims.trace_id.clone(),
            reason: claims.reason.clone(),
            ctx,
        })
    }
}

/// Verifies the `x-flare-ctx` entry of `metadata` and requires a `Staff` actor whose signed
/// permission is `permission`. Missing, duplicate or invalid tokens (including a Staff token
/// signed by a key id the verifier does not accept) are `UNAUTHENTICATED`; a verified non-staff
/// actor, another permission, or a token without a concrete application is `PERMISSION_DENIED`.
pub fn verify_staff_metadata(
    metadata: &MetadataMap,
    verifier: &SignedContextVerifier,
    permission: &str,
) -> std::result::Result<VerifiedStaff, Status> {
    let ctx = verify_staff_context(metadata, verifier)?;
    let claims = require_staff_permission(&ctx, permission)?.clone();
    VerifiedStaff::from_verified(&claims, ctx)?.with_reauthentication_metadata(metadata)
}

/// [`verify_staff_metadata`] admitting any of `codes`.
pub fn verify_staff_metadata_any(
    metadata: &MetadataMap,
    verifier: &SignedContextVerifier,
    codes: &[&str],
) -> std::result::Result<VerifiedStaff, Status> {
    let ctx = verify_staff_context(metadata, verifier)?;
    let claims = require_staff_permission_any(&ctx, codes)?.clone();
    VerifiedStaff::from_verified(&claims, ctx)?.with_reauthentication_metadata(metadata)
}

/// A missing context gets its own message, so a receiver behind a signed-context layer can tell
/// its admin gate's refusal from the layer's.
fn verify_staff_context(
    metadata: &MetadataMap,
    verifier: &SignedContextVerifier,
) -> std::result::Result<Ctx, Status> {
    if metadata
        .get_all(flare_im_server_runtime::grpc::middleware::signed_context::SIGNED_CONTEXT_HEADER)
        .iter()
        .next()
        .is_none()
    {
        return Err(Status::unauthenticated("staff context required"));
    }
    verify_signed_context_metadata(metadata, verifier)
}

/// The RPC gate of a Staff-only admin operation: see [`verify_staff_metadata`].
pub fn require_staff<T>(
    request: &Request<T>,
    verifier: &SignedContextVerifier,
    permission: &str,
) -> std::result::Result<VerifiedStaff, Status> {
    verify_staff_metadata(request.metadata(), verifier, permission)
}

/// [`require_staff`] admitting any of `codes`.
pub fn require_staff_any<T>(
    request: &Request<T>,
    verifier: &SignedContextVerifier,
    codes: &[&str],
) -> std::result::Result<VerifiedStaff, Status> {
    verify_staff_metadata_any(request.metadata(), verifier, codes)
}

/// The verified Staff claims of a context built by [`verify_staff_metadata`] or by the signed
/// context layer, if the actor is Staff.
pub fn staff_claims_of(ctx: &Ctx) -> Option<&SignedContextClaims> {
    staff_claims(ctx)
}

/// A downstream admin call: the verified Staff token forwarded unchanged as `x-flare-ctx`, and
/// nothing else. The gateway signs nothing on this path, so it can only replay what the admin
/// partition signed, within the token's lifetime.
pub fn staff_context_request<T>(payload: T, token: &str) -> Result<Request<T>> {
    let rejected = || {
        ErrorBuilder::new(
            ErrorCode::AuthenticationRequired,
            "staff context required for downstream admin call",
        )
        .build_error()
    };
    // A JWT is printable ASCII; the obs-text bytes HTTP allows are refused too.
    if token.is_empty() || !token.bytes().all(|b| b.is_ascii_graphic()) {
        return Err(rejected());
    }
    let mut request = Request::new(payload);
    flare_im_server_runtime::set_signed_context_token(&mut request, token)
        .map_err(|_| rejected())?;
    Ok(request)
}

/// A Staff-only sensitive admin transport. The credential remains separate from the body.
pub fn staff_reauthenticated_request<T>(payload: T, staff: &VerifiedStaff) -> Result<Request<T>> {
    let mut request = staff_traced_request(payload, staff.token(), &staff.ctx)?;
    if let Some(proof) = staff.reauthentication_proof() {
        let mut value: tonic::metadata::MetadataValue<tonic::metadata::Ascii> =
            proof.parse().map_err(|_| {
                ErrorBuilder::new(
                    ErrorCode::AuthenticationRequired,
                    "invalid staff reauthentication credential",
                )
                .build_error()
            })?;
        value.set_sensitive(true);
        request.metadata_mut().insert(STAFF_REAUTH_HEADER, value);
    }
    Ok(request)
}

/// [`staff_context_request`] plus the request and trace ids of `ctx` as `x-request-id` and
/// `x-trace-id`. They are correlation only: the receiver takes app and actor from the token.
pub fn staff_traced_request<T>(payload: T, token: &str, ctx: &Ctx) -> Result<Request<T>> {
    let mut request = staff_context_request(payload, token)?;
    for (key, value) in [
        (keys::REQUEST_ID, ctx.request_id()),
        (keys::TRACE_ID, ctx.trace_id()),
    ] {
        if value.is_empty() {
            continue;
        }
        if let Ok(value) = tonic::metadata::MetadataValue::try_from(value) {
            request.metadata_mut().insert(key, value);
        }
    }
    Ok(request)
}

#[cfg(test)]
mod tests {
    use super::*;
    use ed25519_dalek::SigningKey;
    use ed25519_dalek::pkcs8::{EncodePrivateKey, EncodePublicKey};
    use flare_im_server_runtime::auth::{KeySet, LEGACY_KID};
    use flare_im_server_runtime::{SignedActorType, SignedContextIdentity, SignedContextSigner};
    use tonic::Code;

    fn pem_pair(seed: u8) -> (String, String) {
        let key = SigningKey::from_bytes(&[seed; 32]);
        (
            key.to_pkcs8_pem(Default::default()).unwrap().to_string(),
            key.verifying_key()
                .to_public_key_pem(Default::default())
                .unwrap(),
        )
    }

    /// A gateway key and a hook key registered under their kids, plus a verifier pinning Staff
    /// to the gateway.
    fn keyed() -> (
        SignedContextSigner,
        SignedContextSigner,
        SignedContextVerifier,
    ) {
        let (gateway_private, gateway_public) = pem_pair(21);
        let (hook_private, hook_public) = pem_pair(22);
        let mut keys = KeySet::empty();
        keys.insert(kid::GATEWAY, &gateway_public).unwrap();
        keys.insert(kid::HOOK, &hook_public).unwrap();
        (
            SignedContextSigner::from_private_key(&gateway_private)
                .unwrap()
                .with_kid(kid::GATEWAY)
                .unwrap(),
            SignedContextSigner::from_private_key(&hook_private)
                .unwrap()
                .with_kid(kid::HOOK)
                .unwrap(),
            SignedContextVerifier::from_key_set(keys).require_staff_kid([kid::GATEWAY]),
        )
    }

    fn staff(app: &str, permission: &str) -> SignedContextIdentity {
        SignedContextIdentity::new(SignedActorType::Staff, "employee-1", app, "req-1")
            .with_staff_grant(None, Some(permission.to_owned()), 3)
            .with_trace_id("trace-1")
    }

    fn with_token<T>(payload: T, token: &str) -> Request<T> {
        let mut request = Request::new(payload);
        request
            .metadata_mut()
            .insert("x-flare-ctx", token.parse().unwrap());
        request
    }

    fn code<T>(result: std::result::Result<T, Status>) -> Code {
        result.map(|_| ()).unwrap_err().code()
    }

    #[test]
    fn a_gateway_signed_staff_context_with_the_route_code_passes() {
        let (gateway, _, verifier) = keyed();
        let token = gateway
            .sign(&staff("app-a", "core:conversations:read"))
            .unwrap();
        let staff = require_staff(
            &with_token((), &token),
            &verifier,
            "core:conversations:read",
        )
        .unwrap();
        assert_eq!(staff.actor_id, "employee-1");
        assert_eq!(staff.app_id, "app-a");
        assert_eq!(staff.tenant_id, None);
        assert_eq!(staff.permission.as_deref(), Some("core:conversations:read"));
        assert_eq!(staff.request_id, "req-1");
        assert_eq!(staff.trace_id.as_deref(), Some("trace-1"));
        assert_eq!(staff.token(), token);
        assert!(staff.is_deployment_staff());
        assert_eq!(staff.ctx.app_id(), Some("app-a"));
        assert_eq!(staff.ctx.user_id(), Some("employee-1"));
        assert_eq!(staff.ctx.trace_id(), "trace-1");
        assert!(staff.require_app("app-a").is_ok());
        assert_eq!(code(staff.require_app("app-b")), Code::PermissionDenied);
        assert!(!format!("{staff:?}").contains(&token));

        let any = require_staff_any(
            &with_token((), &token),
            &verifier,
            &["core:messages:read", "core:conversations:read"],
        )
        .unwrap();
        assert_eq!(any.permission.as_deref(), Some("core:conversations:read"));
    }

    #[test]
    fn staff_reauthentication_is_bounded_private_and_forwarded_separately() {
        let (gateway, _, verifier) = keyed();
        let token = gateway.sign(&staff("app-a", "core:users:read")).unwrap();
        let proof = "header.payload.signature";
        let mut request = with_token((), &token);
        request
            .metadata_mut()
            .insert(STAFF_REAUTH_HEADER, proof.parse().unwrap());
        let staff = require_staff(&request, &verifier, "core:users:read").unwrap();
        assert_eq!(staff.reauthentication_proof(), Some(proof));
        assert!(!format!("{staff:?} {:?}", staff.ctx).contains(proof));
        let forwarded =
            staff_reauthenticated_request(serde_json::json!({"input":"ordinary"}), &staff).unwrap();
        let value = forwarded.metadata().get(STAFF_REAUTH_HEADER).unwrap();
        assert_eq!(value.to_str().unwrap(), proof);
        assert!(value.is_sensitive());
        assert_eq!(
            forwarded.get_ref(),
            &serde_json::json!({"input":"ordinary"})
        );
        assert_eq!(
            forwarded
                .metadata()
                .get("x-flare-ctx")
                .unwrap()
                .to_str()
                .unwrap(),
            token
        );
    }

    #[test]
    fn staff_reauthentication_rejects_ambiguous_or_unbounded_metadata() {
        let (gateway, _, verifier) = keyed();
        let token = gateway.sign(&staff("app-a", "core:users:read")).unwrap();
        for proof in [
            "".to_owned(),
            "not-a-jwt".into(),
            "a.b.c,d.e.f".into(),
            format!(
                "a.b.{}",
                "c".repeat(
                    flare_im_plugin_sdk_protocol::staff_reauth::MAX_STAFF_REAUTH_TOKEN_BYTES
                )
            ),
        ] {
            let mut request = with_token((), &token);
            request
                .metadata_mut()
                .insert(STAFF_REAUTH_HEADER, proof.parse().unwrap());
            assert_eq!(
                code(require_staff(&request, &verifier, "core:users:read")),
                Code::Unauthenticated
            );
        }
        let mut request = with_token((), &token);
        request
            .metadata_mut()
            .append(STAFF_REAUTH_HEADER, "a.b.c".parse().unwrap());
        request
            .metadata_mut()
            .append(STAFF_REAUTH_HEADER, "d.e.f".parse().unwrap());
        assert_eq!(
            code(require_staff(&request, &verifier, "core:users:read")),
            Code::Unauthenticated
        );
        let clean = require_staff(&with_token((), &token), &verifier, "core:users:read").unwrap();
        assert_eq!(clean.reauthentication_proof(), None);
        assert!(
            staff_reauthenticated_request((), &clean)
                .unwrap()
                .metadata()
                .get(STAFF_REAUTH_HEADER)
                .is_none()
        );
    }

    #[test]
    fn missing_duplicate_foreign_kid_and_non_staff_tokens_are_refused() {
        let (gateway, hook, verifier) = keyed();
        assert_eq!(
            code(require_staff(
                &Request::new(()),
                &verifier,
                "core:users:read"
            )),
            Code::Unauthenticated
        );
        let token = gateway.sign(&staff("app-a", "core:users:read")).unwrap();
        let mut duplicated = with_token((), &token);
        duplicated
            .metadata_mut()
            .append("x-flare-ctx", token.parse().unwrap());
        assert_eq!(
            code(require_staff(&duplicated, &verifier, "core:users:read")),
            Code::Unauthenticated
        );
        // A Staff context signed by the hook key: the verifier pins Staff to the gateway.
        let forged = hook.sign(&staff("app-a", "core:users:read")).unwrap();
        assert_eq!(
            code(require_staff(
                &with_token((), &forged),
                &verifier,
                "core:users:read"
            )),
            Code::Unauthenticated
        );
        // A verified non-staff actor is not an employee.
        let service = gateway
            .sign(&SignedContextIdentity::new(
                SignedActorType::Service,
                "flare-im-bridge",
                "app-a",
                "req-2",
            ))
            .unwrap();
        assert_eq!(
            code(require_staff(
                &with_token((), &service),
                &verifier,
                "core:users:read"
            )),
            Code::PermissionDenied
        );
        // Another route's code, or no code at all.
        assert_eq!(
            code(require_staff(
                &with_token((), &token),
                &verifier,
                "core:users:kick"
            )),
            Code::PermissionDenied
        );
        let codeless = gateway
            .sign(
                &SignedContextIdentity::new(SignedActorType::Staff, "employee-1", "app-a", "r")
                    .with_staff_grant(Some("tenant-1".into()), None, 3),
            )
            .unwrap();
        assert_eq!(
            code(require_staff(
                &with_token((), &codeless),
                &verifier,
                "core:users:read"
            )),
            Code::PermissionDenied
        );
        assert_eq!(
            code(require_staff_any(
                &with_token((), &codeless),
                &verifier,
                &["core:users:read", "core:users:kick"]
            )),
            Code::PermissionDenied
        );
        assert_eq!(
            code(require_staff_any(
                &with_token((), &token),
                &verifier,
                &["core:users:kick", "core:app:kick"]
            )),
            Code::PermissionDenied
        );
        // Platform-scoped (no application) and wildcard apps do not reach Core.
        for app in ["", "*"] {
            let scoped = gateway.sign(&staff(app, "core:users:read")).unwrap();
            assert_eq!(
                code(require_staff(
                    &with_token((), &scoped),
                    &verifier,
                    "core:users:read"
                )),
                Code::PermissionDenied,
                "{app:?}"
            );
        }
    }

    #[test]
    fn single_key_deployment_verifies_the_gateway_kid_with_its_only_key() {
        // Until the per-component keys exist a deployment holds one Cell key as `legacy`:
        // a token naming any kid resolves to that key. The pin still reads the header kid, so
        // a Staff token without one (`legacy`) is refused even here: the staff gateway must
        // sign with `kid=gateway` on every deployment.
        let (private, public) = pem_pair(23);
        let signer = SignedContextSigner::from_private_key(&private).unwrap();
        let verifier = SignedContextVerifier::from_public_key(&public)
            .unwrap()
            .require_staff_kid([kid::GATEWAY]);
        assert!(verifier.key_set().is_single_key());
        let kid_less = signer
            .sign(&SignedContextIdentity::new(
                SignedActorType::User,
                "u1",
                "app-a",
                "req-1",
            ))
            .unwrap();
        assert_eq!(verifier.verify(&kid_less).unwrap().kid, LEGACY_KID);
        let token = signer.sign(&staff("app-a", "core:users:read")).unwrap();
        assert!(verifier.verify(&token).is_err());
        assert_eq!(
            code(require_staff(
                &with_token((), &token),
                &verifier,
                "core:users:read"
            )),
            Code::Unauthenticated
        );
        let gateway = SignedContextSigner::from_private_key(&private)
            .unwrap()
            .with_kid(kid::GATEWAY)
            .unwrap();
        let token = gateway.sign(&staff("app-a", "core:users:read")).unwrap();
        let staff = require_staff(&with_token((), &token), &verifier, "core:users:read").unwrap();
        assert_eq!(verifier.verify(&token).unwrap().kid, kid::GATEWAY);
        assert_eq!(staff.app_id, "app-a");
    }

    #[test]
    fn forwarded_requests_carry_only_the_token_and_correlation_ids() {
        let request = staff_context_request((), "a.b.c").unwrap();
        assert_eq!(request.metadata().get("x-flare-ctx").unwrap(), "a.b.c");
        for key in ["authorization", "x-app-id", "x-user-id", "x-actor-id"] {
            assert!(request.metadata().get(key).is_none(), "{key}");
        }
        for token in ["", "a.b c", "a.b.c\n", "a.b.\u{7f}c", "token"] {
            if token == "token" {
                assert!(staff_context_request((), token).is_ok());
            } else {
                assert!(staff_context_request((), token).is_err(), "{token:?}");
            }
        }
        let ctx = std::sync::Arc::new(
            flare_im_server_runtime::context::Context::with_request_id("req-1")
                .with_trace_id("trace-1")
                .with_app_id("app-a")
                .with_user_id("employee-1"),
        );
        let traced = staff_traced_request((), "a.b.c", &ctx).unwrap();
        assert_eq!(traced.metadata().get("x-request-id").unwrap(), "req-1");
        assert_eq!(traced.metadata().get("x-trace-id").unwrap(), "trace-1");
        for key in ["authorization", "x-app-id", "x-user-id"] {
            assert!(traced.metadata().get(key).is_none(), "{key}");
        }
    }

    fn signer(private: &str, key_id: Option<&str>) -> SignedContextSigner {
        let signer = SignedContextSigner::from_private_key(private).unwrap();
        match key_id {
            Some(key_id) => signer.with_kid(key_id).unwrap(),
            None => signer,
        }
    }

    /// A management RPC accepts staff only under the explicit downstream key.
    #[test]
    fn the_management_verifier_pins_staff_to_the_admin_gateway_key() {
        let (gateway_private, gateway_public) = pem_pair(31);
        let (hook_private, hook_public) = pem_pair(32);
        let (admin_private, admin_public) = pem_pair(33);
        let (legacy_private, legacy_public) = pem_pair(34);
        let spec = serde_json::to_string(&std::collections::BTreeMap::from([
            (kid::GATEWAY, gateway_public.as_str()),
            (kid::HOOK, hook_public.as_str()),
            (kid::ADMIN_GATEWAY, admin_public.as_str()),
        ]))
        .unwrap();
        let verifier = required_internal_context_verifier(
            "test",
            Some(spec.as_str()),
            Some(legacy_public.as_str()),
        )
        .unwrap();
        let verifier = management_rpc_verifier(verifier.key_set().clone());
        assert!(!verifier.key_set().is_single_key());
        let read = |token: &str| {
            code(require_staff(
                &with_token((), token),
                &verifier,
                "core:users:read",
            ))
        };

        let token = signer(&admin_private, Some(kid::ADMIN_GATEWAY))
            .sign(&staff("app-a", "core:users:read"))
            .unwrap();
        let verified =
            require_staff(&with_token((), &token), &verifier, "core:users:read").unwrap();
        assert_eq!(verified.app_id, "app-a");
        for (private, key_id) in [
            (&hook_private, Some(kid::HOOK)),
            (&gateway_private, Some(kid::GATEWAY)),
            (&legacy_private, None),
        ] {
            let forged = signer(private, key_id)
                .sign(&staff("app-a", "core:users:read"))
                .unwrap();
            assert!(verifier.verify(&forged).is_err(), "{key_id:?}");
            assert_eq!(read(&forged), Code::Unauthenticated, "{key_id:?}");
        }
        // The pin is on Staff only: a non-staff context under the hook kid still verifies.
        let service = signer(&hook_private, Some(kid::HOOK))
            .sign(&SignedContextIdentity::new(
                SignedActorType::Service,
                "flare-hook-engine",
                "app-a",
                "req-3",
            ))
            .unwrap();
        assert_eq!(verifier.verify(&service).unwrap().kid, kid::HOOK);
    }

    #[test]
    fn the_management_verifier_does_not_fall_back_to_the_cell_key() {
        let (private, public) = pem_pair(35);
        // Blank key-set spec, as an unset variable in a compose file reads.
        let verifier =
            required_internal_context_verifier("test", Some("  "), Some(public.as_str())).unwrap();
        let verifier = management_rpc_verifier(verifier.key_set().clone());
        let token = signer(&private, Some(kid::ADMIN_GATEWAY))
            .sign(&staff("app-a", "core:users:read"))
            .unwrap();
        assert_eq!(
            code(require_staff(
                &with_token((), &token),
                &verifier,
                "core:users:read"
            )),
            Code::Unauthenticated
        );
        let kid_less = signer(&private, None)
            .sign(&staff("app-a", "core:users:read"))
            .unwrap();
        assert_eq!(
            code(require_staff(
                &with_token((), &kid_less),
                &verifier,
                "core:users:read"
            )),
            Code::Unauthenticated
        );
    }

    #[test]
    fn the_production_verifier_needs_a_cell_key() {
        let message = |result: Result<SignedContextVerifier>| match result {
            Ok(_) => panic!("a verifier was built without a usable Cell key"),
            Err(error) => error.to_string(),
        };
        for (keys_spec, single_key) in [(None, None), (Some(""), Some(" "))] {
            let error = message(required_internal_context_verifier(
                "flare-test",
                keys_spec,
                single_key,
            ));
            assert!(error.contains("flare-test"), "{error}");
            assert!(error.contains(INTERNAL_CTX_PUBLIC_KEYS_ENV), "{error}");
            assert!(error.contains(INTERNAL_CTX_PUBLIC_KEY_ENV), "{error}");
        }
        // A malformed spec is refused, not read as no key.
        let error = message(required_internal_context_verifier(
            "flare-test",
            Some("{not json"),
            None,
        ));
        assert!(error.contains(INTERNAL_CTX_PUBLIC_KEYS_ENV), "{error}");
    }
}
