//! Signed identity for Core read RPCs: the conversation read service, Storage Reader and the Sync
//! orchestrator.
//!
//! Every read carries a Cell-signed `x-flare-ctx` ([`SignedIdentityLayer`]): the signed app
//! and actor decide, bare identity metadata that disagrees with them is refused, and unsigned calls
//! are refused. A service without the Cell public key does not start. Callers that have no inbound
//! signature to forward sign as their own `Service` actor ([`sign_service_read`]).

use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, FlareError, Result};
use flare_im_server_runtime::{
    SignedActorType, SignedContextIdentity, SignedContextSigner, SignedContextVerifier,
    SignedIdentityLayer,
};

use crate::push_delivery::{INTERNAL_CTX_PRIVATE_KEY_ENV, INTERNAL_CTX_PUBLIC_KEY_ENV};

fn config_error(message: String) -> FlareError {
    ErrorBuilder::new(ErrorCode::ConfigurationError, &message).build_error()
}

/// The read boundary for `service` from the Cell public key; a missing or unusable key is a
/// startup error.
pub fn signed_read_layer(service: &str, public_key: Option<&str>) -> Result<SignedIdentityLayer> {
    let key = public_key
        .map(str::trim)
        .filter(|key| !key.is_empty())
        .ok_or_else(|| config_error(format!("{service} needs {INTERNAL_CTX_PUBLIC_KEY_ENV}")))?;
    let verifier = SignedContextVerifier::from_public_key(key).map_err(|_| {
        config_error(format!(
            "invalid {INTERNAL_CTX_PUBLIC_KEY_ENV} for {service}"
        ))
    })?;
    Ok(SignedIdentityLayer::new(verifier))
}

/// [`signed_read_layer`] from `FLARE_CORE_INTERNAL_CTX_PUBLIC_KEY`.
pub fn signed_read_layer_from_env(service: &str) -> Result<SignedIdentityLayer> {
    signed_read_layer(service, env_text(INTERNAL_CTX_PUBLIC_KEY_ENV)?.as_deref())
}

/// The Cell signer for a service that reads as itself (`Service` actor), or
/// `None` without `FLARE_CORE_INTERNAL_CTX_PRIVATE_KEY`. A key that is present but
/// unusable is a startup error.
pub fn service_signer_from_env(service: &str) -> Result<Option<SignedContextSigner>> {
    match env_text(INTERNAL_CTX_PRIVATE_KEY_ENV)? {
        Some(key) if !key.trim().is_empty() => SignedContextSigner::from_private_key(key.trim())
            .map(Some)
            .map_err(|_| {
                config_error(format!(
                    "invalid {INTERNAL_CTX_PRIVATE_KEY_ENV} for {service}"
                ))
            }),
        _ => Ok(None),
    }
}

/// The Cell signer from a configured private key; `None` key is `None`, an unusable key is an error.
pub fn service_signer(service: &str, private_key: Option<&str>) -> Result<Option<SignedContextSigner>> {
    match private_key.map(str::trim).filter(|k| !k.is_empty()) {
        Some(key) => SignedContextSigner::from_private_key(key)
            .map(Some)
            .map_err(|_| config_error(format!("invalid internal context private key for {service}"))),
        None => Ok(None),
    }
}

/// [`service_signer_from_env`] for a service whose reads have nothing else to sign them (WAL
/// replay, broker consumers): a missing key is a startup error.
pub fn required_service_signer_from_env(service: &str) -> Result<SignedContextSigner> {
    service_signer_from_env(service)?
        .ok_or_else(|| config_error(format!("{service} needs {INTERNAL_CTX_PRIVATE_KEY_ENV}")))
}

/// A `Service` context token for `app_id`, for reads a service makes on its
/// own behalf (member lists for fan-out, notification preferences). It has no
/// user: services read by app and conversation, never as somebody.
pub fn sign_service_read(
    signer: &SignedContextSigner,
    actor_id: &str,
    app_id: &str,
    request_id: &str,
) -> Result<String> {
    let request_id = if request_id.trim().is_empty() {
        uuid::Uuid::new_v4().to_string()
    } else {
        request_id.to_owned()
    };
    signer
        .sign(&SignedContextIdentity::new(
            SignedActorType::Service,
            actor_id,
            app_id,
            request_id,
        ))
        .map_err(|_| {
            ErrorBuilder::new(
                ErrorCode::ServiceUnavailable,
                "internal read context could not be signed",
            )
            .build_error()
        })
}

fn env_text(name: &str) -> Result<Option<String>> {
    match std::env::var(name) {
        Ok(value) => Ok(Some(value)),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(std::env::VarError::NotUnicode(_)) => {
            Err(config_error(format!("{name} is not valid UTF-8")))
        }
    }
}

#[cfg(test)]
mod tests {
    use ed25519_dalek::SigningKey;
    use ed25519_dalek::pkcs8::EncodePublicKey;

    use super::*;

    fn public_key() -> String {
        SigningKey::from_bytes(&[9; 32])
            .verifying_key()
            .to_public_key_pem(Default::default())
            .unwrap()
    }

    #[test]
    fn a_boundary_needs_a_usable_public_key() {
        assert!(signed_read_layer("t", Some(&public_key())).is_ok());
        assert!(signed_read_layer("t", None).is_err());
        assert!(signed_read_layer("t", Some("   ")).is_err());
        assert!(signed_read_layer("t", Some("not a key")).is_err());
    }
}
