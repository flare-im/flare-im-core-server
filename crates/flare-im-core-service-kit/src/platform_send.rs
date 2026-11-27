//! Verified machine authority for the narrow Platform system-message path.
use flare_im_server_runtime::{SignedActorType, auth::SignedContextClaims};
pub const SYSTEM_MESSAGE_SCOPE: &str = "platform.messages.send";
/// The Platform API's conversation roster read (`ListConversationParticipants` only).
pub const CONVERSATION_READ_SCOPE: &str = "platform.conversations.read";
/// Distinct from the business gateway's Staff context and the Cell's legacy/user signer.
pub const PLATFORM_API_KID: &str = flare_im_server_runtime::auth::kid::API_GATEWAY;
/// Signed request correlation on the private unified Gateway -> Core HTTP hop.
pub const ORIGIN_CONTEXT_HEADER: &str = "x-flare-origin-ctx";

pub fn is_platform_system_sender(claims: &SignedContextClaims) -> bool {
    is_platform_machine(claims, SYSTEM_MESSAGE_SCOPE)
}

/// A Platform API key reading a conversation roster: the API key's service account, signed with
/// the API gateway's own key (`kid=api-gateway`, which never resolves to the Cell key), carrying
/// the key id as credential and exactly the read scope.
pub fn is_platform_conversation_reader(claims: &SignedContextClaims) -> bool {
    is_platform_machine(claims, CONVERSATION_READ_SCOPE)
}

fn is_platform_machine(claims: &SignedContextClaims, scope: &str) -> bool {
    claims.actor_type == SignedActorType::Service
        && claims.kid == PLATFORM_API_KID
        && claims.roles == [scope]
        && !claims.actor_id.trim().is_empty()
        && claims.credential_id.as_deref().is_some_and(|id| {
            id.len() == 12
                && id
                    .bytes()
                    .all(|b| b.is_ascii_uppercase() || (b'2'..=b'7').contains(&b))
        })
}
