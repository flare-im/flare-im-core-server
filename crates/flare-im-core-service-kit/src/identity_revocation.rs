use flare_im_core_contracts::domain::app::is_valid_app_id;
use flare_im_core_protocol_grpc::auth_revoke::RevokeIdentitySessionsRequest;
use flare_im_server_runtime::{SignedActorType, SignedContextClaims};
use tonic::Status;

use crate::trusted_integration::TrustedIntegrationPrincipals;

pub fn validate_identity_revocation(
    trusted: &TrustedIntegrationPrincipals,
    claims: &SignedContextClaims,
    input: &RevokeIdentitySessionsRequest,
) -> Result<(), Status> {
    if claims.actor_type != SignedActorType::Service
        || !trusted.contains(&claims.actor_id)
        || claims.roles.as_slice() != ["identity.revoke"]
        || claims.permission.is_some()
        || !is_valid_app_id(&claims.app_id)
    {
        return Err(Status::permission_denied(
            "identity revocation owner required",
        ));
    }
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()
        .and_then(|duration| i64::try_from(duration.as_millis()).ok())
        .ok_or_else(|| Status::unavailable("identity revocation clock unavailable"))?;
    if input.user_id.is_empty()
        || input.user_id.len() > 128
        || input.user_id.chars().any(char::is_control)
        || uuid::Uuid::parse_str(&input.revocation_id).is_err()
        || input.cutoff_ms <= 0
        || input.cutoff_ms > now.saturating_add(30_000)
        || input.session_ids.len() > 100
        || input
            .session_ids
            .iter()
            .any(|sid| uuid::Uuid::parse_str(sid).is_err())
    {
        return Err(Status::invalid_argument(
            "invalid identity revocation intent",
        ));
    }
    Ok(())
}
