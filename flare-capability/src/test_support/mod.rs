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
    member_tenant: Option<&str>,
    target_tenant: Option<&str>,
) -> (tonic::metadata::MetadataMap, SignedContextVerifier) {
    staff_context_metadata_for_kid(
        "gateway",
        staff_id,
        permission,
        reason,
        request_id,
        member_tenant,
        target_tenant,
    )
}

pub(crate) fn staff_context_metadata_for_kid(
    key_id: &str,
    staff_id: &str,
    permission: &str,
    reason: Option<&str>,
    request_id: &str,
    member_tenant: Option<&str>,
    target_tenant: Option<&str>,
) -> (tonic::metadata::MetadataMap, SignedContextVerifier) {
    let key = SigningKey::from_bytes(&[61; 32]);
    let signer = SignedContextSigner::from_private_key(
        key.to_pkcs8_pem(Default::default()).unwrap().as_str(),
    )
    .unwrap()
    .with_kid(key_id)
    .unwrap();
    let verifier = SignedContextVerifier::from_public_key(
        &key.verifying_key()
            .to_public_key_pem(Default::default())
            .unwrap(),
    )
    .unwrap()
    .require_staff_kid([key_id]);
    let mut identity =
        SignedContextIdentity::new(SignedActorType::Staff, staff_id, "app-a", request_id)
            .with_staff_grant(member_tenant.map(str::to_owned), Some(permission.into()), 1);
    if let Some(target) = target_tenant {
        identity = identity.with_tenant_scope(target);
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

/// Cell 内部上下文的签名与验签密钥（同一对）。
pub(crate) struct CellKeys {
    pub signer: SignedContextSigner,
    pub verifier: SignedContextVerifier,
}

pub(crate) fn cell_keys(seed: u8) -> CellKeys {
    let key = ed25519_dalek::SigningKey::from_bytes(&[seed; 32]);
    let private = key.to_pkcs8_pem(Default::default()).unwrap();
    let public = key
        .verifying_key()
        .to_public_key_pem(Default::default())
        .unwrap();
    CellKeys {
        signer: SignedContextSigner::from_private_key(&private).unwrap(),
        verifier: SignedContextVerifier::from_public_key(&public).unwrap(),
    }
}

/// 验过签的调用方上下文（带原始令牌）。
pub(crate) fn signed_ctx(
    keys: &CellKeys,
    actor: SignedActorType,
    id: &str,
    app: &str,
) -> flare_im_server_runtime::context::Ctx {
    let request_id = format!("req-{}", uuid::Uuid::new_v4().simple());
    let token = keys
        .signer
        .sign(&SignedContextIdentity::new(actor, id, app, &request_id))
        .unwrap();
    let mut metadata = tonic::metadata::MetadataMap::new();
    metadata.insert("x-flare-ctx", token.parse().unwrap());
    flare_im_server_runtime::grpc::middleware::signed_context::verify_signed_context_metadata(
        &metadata,
        &keys.verifier,
    )
    .unwrap()
}
