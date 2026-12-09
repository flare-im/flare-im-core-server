//! The platform card signs the write. Its originating user signs the policy context.

use std::sync::Arc;

use flare_im_core_contracts::Ctx;
use flare_im_core_service_kit::plugin_platform::{
    CARD_POST_USER_CONTEXT_HEADER, is_card_post_context,
};
use flare_im_server_runtime::auth::{SignedActorType, SignedContextVerifier};
use flare_im_server_runtime::grpc::middleware::signed_context::{
    SIGNED_CONTEXT_HEADER, VerifiedContext, verify_signed_context_metadata,
};
use tonic::Status;
use tonic::metadata::MetadataMap;

use crate::application::commands::CardPostPolicyContext;

pub(super) fn with_card_policy_context(
    ctx: &Ctx,
    metadata: &MetadataMap,
    verifier: Option<&SignedContextVerifier>,
) -> Result<Ctx, Status> {
    let Some(card) = ctx
        .get_data::<VerifiedContext>()
        .and_then(VerifiedContext::claims)
        .filter(|claims| is_card_post_context(claims))
    else {
        return Ok(ctx.clone());
    };
    let verifier = verifier.ok_or_else(|| Status::unavailable("card user verifier unavailable"))?;
    let mut origin = MetadataMap::new();
    for token in metadata.get_all(CARD_POST_USER_CONTEXT_HEADER).iter() {
        origin.append(SIGNED_CONTEXT_HEADER, token.clone());
    }
    let user_ctx = verify_signed_context_metadata(&origin, verifier)?;
    let user = user_ctx
        .get_data::<VerifiedContext>()
        .and_then(VerifiedContext::claims)
        .ok_or_else(|| Status::unauthenticated("signed card user required"))?;
    if user.actor_type != SignedActorType::User
        || is_card_post_context(user)
        || user.app_id != card.app_id
        || user.actor_id != card.actor_id
    {
        return Err(Status::permission_denied("card user context mismatch"));
    }
    Ok(Arc::new(ctx.insert_data(CardPostPolicyContext(user_ctx))))
}

#[cfg(test)]
mod tests {
    use super::*;
    use ed25519_dalek::pkcs8::{EncodePrivateKey, EncodePublicKey};
    use flare_im_core_service_kit::plugin_platform::{CARD_POST_KID, CARD_POST_ROLE};
    use flare_im_server_runtime::auth::{KeySet, SignedContextIdentity, SignedContextSigner};

    #[test]
    fn verifies_the_original_user_without_granting_the_card_signer_user_authority() {
        let material = |seed| {
            let key = ed25519_dalek::SigningKey::from_bytes(&[seed; 32]);
            (
                key.to_pkcs8_pem(Default::default()).unwrap(),
                key.verifying_key()
                    .to_public_key_pem(Default::default())
                    .unwrap(),
            )
        };
        let (card_private, card_public) = material(1);
        let (user_private, user_public) = material(2);
        let verifier = SignedContextVerifier::from_key_set(
            KeySet::from_json(
                &serde_json::json!({
                    (CARD_POST_KID): card_public,
                    "api-gateway": user_public,
                })
                .to_string(),
            )
            .unwrap(),
        );
        let signer = SignedContextSigner::from_private_key(&user_private)
            .unwrap()
            .with_kid("api-gateway")
            .unwrap();
        let card = SignedContextSigner::from_private_key(&card_private)
            .unwrap()
            .with_kid(CARD_POST_KID)
            .unwrap()
            .sign(
                &SignedContextIdentity::new(SignedActorType::User, "actor", "app", "card")
                    .with_roles(vec![CARD_POST_ROLE.into()]),
            )
            .unwrap();
        let mut card_metadata = MetadataMap::new();
        card_metadata.insert(SIGNED_CONTEXT_HEADER, card.parse().unwrap());
        let card_ctx = verify_signed_context_metadata(&card_metadata, &verifier).unwrap();

        assert!(with_card_policy_context(&card_ctx, &MetadataMap::new(), Some(&verifier)).is_err());
        for (kind, actor, app) in [
            (SignedActorType::User, "actor", "app"),
            (SignedActorType::User, "other", "app"),
            (SignedActorType::User, "actor", "other"),
            (SignedActorType::Service, "actor", "app"),
        ] {
            let token = signer
                .sign(&SignedContextIdentity::new(kind, actor, app, "dispatch"))
                .unwrap();
            let mut metadata = MetadataMap::new();
            metadata.insert(CARD_POST_USER_CONTEXT_HEADER, token.parse().unwrap());
            let result = with_card_policy_context(&card_ctx, &metadata, Some(&verifier));
            if kind == SignedActorType::User && actor == "actor" && app == "app" {
                let result = result.unwrap();
                assert_eq!(result.request_id(), "card");
                assert_eq!(
                    result
                        .get_data::<CardPostPolicyContext>()
                        .unwrap()
                        .0
                        .request_id(),
                    "dispatch"
                );
                metadata.append(CARD_POST_USER_CONTEXT_HEADER, token.parse().unwrap());
                assert!(with_card_policy_context(&card_ctx, &metadata, Some(&verifier)).is_err());
            } else {
                assert_eq!(result.err().unwrap().code(), tonic::Code::PermissionDenied);
            }
        }
        let mut metadata = MetadataMap::new();
        metadata.insert(CARD_POST_USER_CONTEXT_HEADER, card.parse().unwrap());
        assert_eq!(
            with_card_policy_context(&card_ctx, &metadata, Some(&verifier))
                .err()
                .unwrap()
                .code(),
            tonic::Code::PermissionDenied
        );
    }
}
