//! Which signed `Service` actors may read through `ConversationReadService`.
//!
//! The read boundary verifies the token; this decides whether a verified service is one the
//! conversation service answers:
//! - a Core service (its service-name constant, or the deployment's override of it) or a
//!   business integration service the deployment trusts (`FLARE_CORE_TRUSTED_INTEGRATION_PRINCIPALS`),
//!   signed with the Cell key;
//! - a Platform API key's service account, recognised by the API gateway's own signing key
//!   (`kid=api-gateway`, which never resolves to the Cell key) plus the read scope and the key id,
//!   and only for the participant roster. Its actor id is the API key's service account, so it
//!   cannot be listed in advance.
//!
//! Users and tenant administrators are not services and pass through to the handler's own checks.

use flare_im_core_contracts::service_names::is_core_service;
use flare_im_core_service_kit::platform_send::{PLATFORM_API_KID, is_platform_conversation_reader};
use flare_im_core_service_kit::trusted_integration::TrustedIntegrationPrincipals;
use flare_im_server_runtime::context::Context;
use flare_im_server_runtime::{SignedActorType, VerifiedContext};
use tonic::Status;

/// What a read asks for: the participant roster is the only read a Platform key may make.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum ReadKind {
    Participants,
    Other,
}

pub(super) fn admit_service_reader(
    ctx: &Context,
    trusted: &TrustedIntegrationPrincipals,
    kind: ReadKind,
) -> Result<(), Status> {
    let Some(claims) = ctx
        .get_data::<VerifiedContext>()
        .and_then(VerifiedContext::claims)
    else {
        // The read boundary already refused every unsigned call.
        return Ok(());
    };
    if claims.actor_type != SignedActorType::Service {
        return Ok(());
    }
    let admitted = if claims.kid == PLATFORM_API_KID {
        kind == ReadKind::Participants && is_platform_conversation_reader(claims)
    } else {
        is_core_service(&claims.actor_id) || trusted.contains(&claims.actor_id)
    };
    if admitted {
        Ok(())
    } else {
        Err(Status::permission_denied(
            "service is not a conversation reader",
        ))
    }
}
