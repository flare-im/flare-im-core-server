//! Test support: the gateway-signed Staff context as it arrives in gRPC metadata.
use ed25519_dalek::{
    SigningKey,
    pkcs8::{EncodePrivateKey, EncodePublicKey},
};
use flare_im_core_capability_core::plugin::staff_reauth::STAFF_REAUTH_HEADER;
use flare_im_core_service_kit::staff_context::VerifiedStaff;
use flare_im_server_runtime::{
    SignedActorType, SignedContextIdentity, SignedContextSigner, SignedContextVerifier,
};

/// The gateway-signed Staff `x-flare-ctx` of one attempt for `app-a`, as admin-gateway forwards
/// it, and the verifier the admin RPCs check it with (Staff pinned to `kid=gateway`).
pub(crate) fn staff_context_metadata(
    staff_id: &str,
    permission: &str,
    reason: Option<&str>,
    request_id: &str,
    member_organization: Option<&str>,
    target_organization: Option<&str>,
) -> (tonic::metadata::MetadataMap, SignedContextVerifier) {
    let key = SigningKey::from_bytes(&[61; 32]);
    let signer = SignedContextSigner::from_private_key(
        key.to_pkcs8_pem(Default::default()).unwrap().as_str(),
    )
    .unwrap()
    .with_kid("gateway")
    .unwrap();
    let verifier = SignedContextVerifier::from_public_key(
        &key.verifying_key()
            .to_public_key_pem(Default::default())
            .unwrap(),
    )
    .unwrap()
    .require_staff_kid(["gateway"]);
    let mut identity =
        SignedContextIdentity::new(SignedActorType::Staff, staff_id, "app-a", request_id)
            .with_staff_grant(
                member_organization.map(str::to_owned),
                Some(permission.into()),
                1,
            );
    if let Some(target) = target_organization {
        identity = identity.with_organization_scope(target);
    }
    if let Some(reason) = reason {
        identity = identity.with_reason(reason);
    }
    let token = signer.sign(&identity).unwrap();
    let mut metadata = tonic::metadata::MetadataMap::new();
    metadata.insert("x-flare-ctx", token.parse().unwrap());
    (metadata, verifier)
}

/// `staff` carrying `proof` as its `x-flare-staff-reauth` transport header.
pub(crate) fn with_reauthentication_proof(staff: VerifiedStaff, proof: &str) -> VerifiedStaff {
    let mut metadata = tonic::metadata::MetadataMap::new();
    metadata.insert(STAFF_REAUTH_HEADER, proof.parse().unwrap());
    staff.with_reauthentication_metadata(&metadata).unwrap()
}
