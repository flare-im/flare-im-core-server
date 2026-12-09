//! `CapabilityService.Dispatch` 的可信入口：验 `x-flare-ctx` 签名上下文，得到
//! [`VerifiedDispatchOrigin`] 并建立应用上下文；application 只接收验过的来源。

use flare_im_server_runtime::{SignedActorType, SignedContextVerifier};
use tonic::Status;
use tonic::metadata::MetadataMap;

use crate::domain::aggregate::capability::{DISPATCH_IDENTITY_MISMATCH, VerifiedDispatchOrigin};

/// Exactly one signed context header, at most 8 KiB, that verifies; anything else is
/// `UNAUTHENTICATED`.
pub(crate) fn verify_dispatch_origin<'a>(
    metadata: &'a MetadataMap,
    verifier: &SignedContextVerifier,
) -> Result<(VerifiedDispatchOrigin, &'a str), Status> {
    let mut headers = metadata.get_all("x-flare-ctx").iter();
    let token = headers
        .next()
        .ok_or_else(|| Status::unauthenticated("signed dispatch context required"))?
        .to_str()
        .map_err(|_| Status::unauthenticated("invalid signed dispatch context"))?;
    if headers.next().is_some() || token.len() > 8192 {
        return Err(Status::unauthenticated("invalid signed dispatch context"));
    }
    let claims = verifier
        .verify(token)
        .map_err(|_| Status::unauthenticated("invalid signed dispatch context"))?;
    Ok((
        VerifiedDispatchOrigin::new(
            claims.actor_type == SignedActorType::User,
            claims.app_id,
            claims.actor_id,
            claims.request_id,
            claims.roles,
        ),
        token,
    ))
}

/// The request body must name the signed user, application and request: `PERMISSION_DENIED`
/// otherwise.
pub(crate) fn require_user_binding(
    origin: &VerifiedDispatchOrigin,
    app_id: &str,
    user_id: &str,
    request_id: &str,
) -> Result<(), Status> {
    origin
        .require_user_binding(app_id, user_id, request_id)
        .map_err(|_| Status::permission_denied(DISPATCH_IDENTITY_MISMATCH))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::application::commands::dispatch_context;
    use base64::Engine;
    use base64::engine::general_purpose::URL_SAFE_NO_PAD;
    use ed25519_dalek::{
        Signer, SigningKey,
        pkcs8::{EncodePrivateKey, EncodePublicKey},
    };
    use flare_im_server_runtime::{SignedContextIdentity, SignedContextSigner};

    fn key(seed: u8) -> SigningKey {
        SigningKey::from_bytes(&[seed; 32])
    }

    fn signer(seed: u8) -> SignedContextSigner {
        SignedContextSigner::from_private_key(&key(seed).to_pkcs8_pem(Default::default()).unwrap())
            .unwrap()
    }

    fn verifier(seed: u8) -> SignedContextVerifier {
        SignedContextVerifier::from_public_key(
            &key(seed)
                .verifying_key()
                .to_public_key_pem(Default::default())
                .unwrap(),
        )
        .unwrap()
    }

    fn token(signer: &SignedContextSigner, actor: SignedActorType) -> String {
        signer
            .sign(&SignedContextIdentity::new(actor, "u1", "app-a", "r1"))
            .unwrap()
    }

    /// `token` with its claims edited and, when `resign`, signed again under key `54`.
    fn edited(token: &str, resign: bool, edit: impl FnOnce(&mut serde_json::Value)) -> String {
        let mut parts = token.split('.');
        let (header, payload, signature) = (
            parts.next().unwrap(),
            parts.next().unwrap(),
            parts.next().unwrap(),
        );
        let mut claims: serde_json::Value =
            serde_json::from_slice(&URL_SAFE_NO_PAD.decode(payload).unwrap()).unwrap();
        edit(&mut claims);
        let signed = format!(
            "{header}.{}",
            URL_SAFE_NO_PAD.encode(serde_json::to_vec(&claims).unwrap())
        );
        let signature = if resign {
            URL_SAFE_NO_PAD.encode(key(54).sign(signed.as_bytes()).to_bytes())
        } else {
            signature.to_owned()
        };
        format!("{signed}.{signature}")
    }

    fn metadata(tokens: &[&str]) -> MetadataMap {
        let mut metadata = MetadataMap::new();
        for token in tokens {
            metadata.append("x-flare-ctx", token.parse().unwrap());
        }
        metadata
    }

    /// Security §2 step 1 at the dispatch entry: missing, repeated, oversized, forged, foreign-key,
    /// tampered, expired, wrong-audience and wrong-purpose contexts are all `UNAUTHENTICATED`.
    #[test]
    fn every_unverifiable_dispatch_context_is_unauthenticated() {
        let good = token(&signer(54), SignedActorType::User);
        let expired = edited(&good, true, |claims| {
            claims["iat"] = serde_json::json!(1_000);
            claims["exp"] = serde_json::json!(1_060);
        });
        let tampered = edited(&good, false, |claims| claims["app_id"] = "app-b".into());
        let audience = token(
            &signer(54)
                .with_scope("other-audience", "other-use")
                .unwrap(),
            SignedActorType::User,
        );
        let oversized = "a".repeat(8193);
        let cases: [(&[&str], &str); 9] = [
            (&[], "signed dispatch context required"),
            (&[&good, &good], "invalid signed dispatch context"),
            (&[&oversized], "invalid signed dispatch context"),
            (&["forged"], "invalid signed dispatch context"),
            (
                &[&token(&signer(7), SignedActorType::User)],
                "invalid signed dispatch context",
            ),
            (&[&tampered], "invalid signed dispatch context"),
            (&[&expired], "invalid signed dispatch context"),
            (&[&audience], "invalid signed dispatch context"),
            (
                &[&edited(&good, true, |c| c["token_use"] = "other".into())],
                "invalid signed dispatch context",
            ),
        ];
        for (tokens, message) in cases {
            let status = verify_dispatch_origin(&metadata(tokens), &verifier(54)).unwrap_err();
            assert_eq!(status.code(), tonic::Code::Unauthenticated, "{message}");
            assert_eq!(status.message(), message);
        }
        // The edit helper itself keeps a valid token valid.
        let resigned = edited(&good, true, |_| {});
        assert!(verify_dispatch_origin(&metadata(&[&resigned]), &verifier(54)).is_ok());
    }

    #[test]
    fn a_verified_origin_binds_only_its_own_user_app_and_request() {
        let good = token(&signer(54), SignedActorType::User);
        let (origin, _) = verify_dispatch_origin(&metadata(&[&good]), &verifier(54)).unwrap();
        assert!(require_user_binding(&origin, "app-a", "u1", "r1").is_ok());
        for (app, user, request) in [
            ("other", "u1", "r1"),
            ("app-a", "other", "r1"),
            ("app-a", "u1", "other"),
        ] {
            let status = require_user_binding(&origin, app, user, request).unwrap_err();
            assert_eq!(status.code(), tonic::Code::PermissionDenied);
            assert_eq!(status.message(), DISPATCH_IDENTITY_MISMATCH);
        }
        let service = token(&signer(54), SignedActorType::Service);
        let (service, _) = verify_dispatch_origin(&metadata(&[&service]), &verifier(54)).unwrap();
        let status = require_user_binding(&service, "app-a", "u1", "r1").unwrap_err();
        assert_eq!(status.code(), tonic::Code::PermissionDenied);
    }

    #[test]
    fn the_dispatch_context_carries_the_verified_identity() {
        let good = token(&signer(54), SignedActorType::User);
        let ctx = dispatch_context(
            verify_dispatch_origin(&metadata(&[&good]), &verifier(54))
                .unwrap()
                .0,
        );
        assert_eq!(ctx.request_id(), "r1");
        assert_eq!(ctx.app_id(), Some("app-a"));
        assert_eq!(ctx.user_id(), Some("u1"));
        assert!(ctx.get_data::<VerifiedDispatchOrigin>().is_some());
    }
}
