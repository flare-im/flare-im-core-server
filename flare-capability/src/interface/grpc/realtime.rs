//! `flare.capability.v1.RealtimeService`: a trusted integration's non-durable wake-up to the
//! online connections of a user list or of a conversation's members.
//!
//! Only a Cell-signed `Service` context whose actor is in `FLARE_CORE_TRUSTED_INTEGRATION_PRINCIPALS`
//! is accepted; the tenant comes from the signature. The packet takes the `im.realtime.deliver`
//! path (Push Proxy `PushCapability`, 32 users per call). Missing verifier, push path or
//! conversation reader: fail closed (UNAVAILABLE).

use std::sync::Arc;

use flare_grpc_proto::capability::realtime_service_server::RealtimeService;
use flare_grpc_proto::capability::{
    DeliverRealtimeRequest, DeliverRealtimeResponse, deliver_realtime_request::Audience,
};
use flare_im_core_contracts::tenant::normalize_tenant_id;
use flare_im_core_service_kit::trusted_integration::TrustedIntegrationPrincipals;
use flare_im_server_runtime::auth::{SignedActorType, SignedContextVerifier};
use flare_im_server_runtime::grpc::middleware::signed_context::{
    VerifiedContext, verify_signed_context_metadata,
};
use tonic::{Request, Response, Status};

use crate::domain::aggregate::capability::CapabilityError;
use crate::domain::ports::realtime_delivery::{
    ConversationAudience, RealtimePacket, RealtimePacketDelivery,
};

/// Largest audience of one wake-up, users or conversation members.
pub const MAX_WAKE_RECIPIENTS: usize = 1000;
/// `PushCapability` takes at most this many users per call.
const PUSH_BATCH: usize = 32;
const MAX_NAME_BYTES: usize = 64;
const MAX_PAYLOAD_BYTES: usize = 6 * 1024;
const MAX_TTL_MS: u32 = 120_000;
/// The namespace prefix Core and its plugins use.
const RESERVED_NAMESPACE: &str = "flare.";

#[derive(Clone)]
pub struct RealtimeGrpcServer {
    verifier: Option<SignedContextVerifier>,
    trusted: TrustedIntegrationPrincipals,
    delivery: Option<Arc<dyn RealtimePacketDelivery>>,
    audience: Option<Arc<dyn ConversationAudience>>,
}

impl RealtimeGrpcServer {
    pub fn new(
        verifier: Option<SignedContextVerifier>,
        trusted: TrustedIntegrationPrincipals,
        delivery: Option<Arc<dyn RealtimePacketDelivery>>,
        audience: Option<Arc<dyn ConversationAudience>>,
    ) -> Self {
        Self {
            verifier,
            trusted,
            delivery,
            audience,
        }
    }

    /// The signed tenant and request id of a trusted integration principal.
    fn authorize<T>(&self, request: &Request<T>) -> Result<(String, String), Status> {
        let verifier = self
            .verifier
            .as_ref()
            .ok_or_else(|| Status::unavailable("realtime identity verifier not configured"))?;
        let ctx = verify_signed_context_metadata(request.metadata(), verifier)?;
        let claims = ctx
            .get_data::<VerifiedContext>()
            .and_then(|verified| verified.claims())
            .ok_or_else(|| Status::unauthenticated("signed service identity required"))?;
        if claims.actor_type != SignedActorType::Service || !self.trusted.contains(&claims.actor_id)
        {
            return Err(Status::permission_denied(
                "actor not permitted to deliver realtime packets",
            ));
        }
        if claims.tenant_id.trim().is_empty()
            || claims.tenant_id != normalize_tenant_id(&claims.tenant_id)
        {
            return Err(Status::permission_denied("non-canonical tenant identity"));
        }
        Ok((claims.tenant_id.clone(), claims.request_id.clone()))
    }
}

/// Lowercase `[a-z][a-z0-9._-]*`, at most 64 bytes.
fn valid_name(value: &str) -> bool {
    let bytes = value.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= MAX_NAME_BYTES
        && bytes[0].is_ascii_lowercase()
        && bytes.iter().all(|b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'_' | b'-')
        })
}

fn valid_id(value: &str) -> bool {
    !value.trim().is_empty() && value.len() <= 128 && !value.chars().any(char::is_control)
}

fn validate(request: &DeliverRealtimeRequest) -> Result<(), Status> {
    let invalid = |why: &str| Err(Status::invalid_argument(why.to_string()));
    if !valid_name(&request.namespace) || request.namespace.starts_with(RESERVED_NAMESPACE) {
        return invalid("namespace must be lowercase dotted, at most 64 bytes, not flare.*");
    }
    if !valid_name(&request.packet_type) {
        return invalid("packet_type must be lowercase dotted, at most 64 bytes");
    }
    if request.payload.len() > MAX_PAYLOAD_BYTES {
        return invalid("payload exceeds 6 KiB");
    }
    if !(1..=MAX_TTL_MS).contains(&request.ttl_ms) {
        return invalid("ttl_ms must be 1..=120000");
    }
    match &request.audience {
        Some(Audience::Users(users)) => {
            let unique = users
                .user_ids
                .iter()
                .collect::<std::collections::BTreeSet<_>>()
                .len()
                == users.user_ids.len();
            if users.user_ids.is_empty()
                || users.user_ids.len() > MAX_WAKE_RECIPIENTS
                || !unique
                || !users.user_ids.iter().all(|id| valid_id(id))
            {
                return invalid("users must be 1..=1000 unique user ids");
            }
        }
        Some(Audience::ConversationId(id)) if valid_id(id) => {}
        _ => return invalid("users or conversation_id required"),
    }
    Ok(())
}

fn status(error: CapabilityError) -> Status {
    match error {
        CapabilityError::PolicyDenied(_) => {
            Status::failed_precondition("conversation unavailable for realtime delivery")
        }
        _ => Status::unavailable("realtime delivery unavailable"),
    }
}

#[tonic::async_trait]
impl RealtimeService for RealtimeGrpcServer {
    async fn deliver(
        &self,
        request: Request<DeliverRealtimeRequest>,
    ) -> Result<Response<DeliverRealtimeResponse>, Status> {
        let (tenant_id, request_id) = self.authorize(&request)?;
        let body = request.into_inner();
        validate(&body)?;
        let delivery = self
            .delivery
            .as_ref()
            .ok_or_else(|| Status::unavailable("realtime delivery path not configured"))?;
        let (conversation_id, user_ids) = match body.audience {
            Some(Audience::Users(users)) => (String::new(), users.user_ids),
            Some(Audience::ConversationId(conversation_id)) => {
                let audience = self.audience.as_ref().ok_or_else(|| {
                    Status::unavailable("conversation reader for realtime not configured")
                })?;
                let members = audience
                    .active_members(&tenant_id, &conversation_id, &request_id, MAX_WAKE_RECIPIENTS)
                    .await
                    .map_err(status)?
                    .ok_or_else(|| {
                        Status::failed_precondition(
                            "conversation has more than 1000 members; wake it with a stored message",
                        )
                    })?;
                (conversation_id, members)
            }
            None => unreachable!("validated"),
        };
        let delivery_id = uuid::Uuid::new_v4().to_string();
        let expires_at_ms = chrono::Utc::now().timestamp_millis() + i64::from(body.ttl_ms);
        // At most once: a failed batch is reported, the batches before it stay delivered.
        for batch in user_ids.chunks(PUSH_BATCH) {
            delivery
                .deliver(&RealtimePacket {
                    tenant_id: tenant_id.clone(),
                    request_id: request_id.clone(),
                    plugin_id: body.namespace.clone(),
                    conversation_id: conversation_id.clone(),
                    user_ids: batch.to_vec(),
                    packet_type: body.packet_type.clone(),
                    payload_json: body.payload.clone(),
                    delivery_id: delivery_id.clone(),
                    expires_at_ms,
                })
                .await
                .map_err(status)?;
        }
        Ok(Response::new(DeliverRealtimeResponse {
            delivery_id,
            recipient_count: user_ids.len() as u32,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ed25519_dalek::SigningKey;
    use ed25519_dalek::pkcs8::{EncodePrivateKey, EncodePublicKey};
    use flare_grpc_proto::capability::RealtimeUsers;
    use flare_im_server_runtime::{SignedContextIdentity, SignedContextSigner};
    use std::sync::Mutex;

    #[derive(Default)]
    struct Recorded(Mutex<Vec<RealtimePacket>>);

    #[async_trait::async_trait]
    impl RealtimePacketDelivery for Recorded {
        async fn deliver(
            &self,
            packet: &RealtimePacket,
        ) -> crate::domain::aggregate::capability::Result<()> {
            self.0.lock().unwrap().push(packet.clone());
            Ok(())
        }
    }

    struct Members(usize);

    #[async_trait::async_trait]
    impl ConversationAudience for Members {
        async fn active_members(
            &self,
            tenant_id: &str,
            conversation_id: &str,
            _: &str,
            limit: usize,
        ) -> crate::domain::aggregate::capability::Result<Option<Vec<String>>> {
            assert_eq!((tenant_id, conversation_id), ("app-a", "2ACONV"));
            Ok((self.0 <= limit).then(|| (0..self.0).map(|i| format!("m{i}")).collect()))
        }
    }

    fn keys() -> (SignedContextSigner, SignedContextVerifier) {
        let key = SigningKey::from_bytes(&[71; 32]);
        let private = key.to_pkcs8_pem(Default::default()).unwrap();
        let public = key
            .verifying_key()
            .to_public_key_pem(Default::default())
            .unwrap();
        (
            SignedContextSigner::from_private_key(&private).unwrap(),
            SignedContextVerifier::from_public_key(&public).unwrap(),
        )
    }

    fn server(members: usize) -> (Arc<Recorded>, RealtimeGrpcServer, SignedContextSigner) {
        let (signer, verifier) = keys();
        let recorded = Arc::new(Recorded::default());
        let server = RealtimeGrpcServer::new(
            Some(verifier),
            TrustedIntegrationPrincipals::parse("integration"),
            Some(recorded.clone() as Arc<dyn RealtimePacketDelivery>),
            Some(Arc::new(Members(members))),
        );
        (recorded, server, signer)
    }

    fn request(
        signer: &SignedContextSigner,
        actor_type: SignedActorType,
        actor: &str,
        audience: Audience,
    ) -> Request<DeliverRealtimeRequest> {
        let token = signer
            .sign(&SignedContextIdentity::new(
                actor_type, actor, "app-a", "req-wake",
            ))
            .unwrap();
        let mut request = Request::new(DeliverRealtimeRequest {
            audience: Some(audience),
            namespace: "relation".into(),
            packet_type: "state.changed".into(),
            payload: b"opaque".to_vec(),
            ttl_ms: 30_000,
        });
        request
            .metadata_mut()
            .insert("x-flare-ctx", token.parse().unwrap());
        request
    }

    fn users(count: usize) -> Audience {
        Audience::Users(RealtimeUsers {
            user_ids: (0..count).map(|i| format!("u{i}")).collect(),
        })
    }

    #[tokio::test]
    async fn a_trusted_integration_wakes_users_in_push_batches() {
        let (recorded, server, signer) = server(0);
        let answer = server
            .deliver(request(
                &signer,
                SignedActorType::Service,
                "integration",
                users(70),
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(answer.recipient_count, 70);
        let packets = recorded.0.lock().unwrap();
        assert_eq!(
            packets.iter().map(|p| p.user_ids.len()).collect::<Vec<_>>(),
            vec![32, 32, 6]
        );
        assert!(packets.iter().all(|p| p.tenant_id == "app-a"
            && p.plugin_id == "relation"
            && p.conversation_id.is_empty()
            && p.payload_json == b"opaque"
            && p.delivery_id == answer.delivery_id));
    }

    #[tokio::test]
    async fn a_conversation_wakes_its_members_up_to_the_limit() {
        let (recorded, small, signer) = server(40);
        let audience = || Audience::ConversationId("2ACONV".into());
        let answer = small
            .deliver(request(
                &signer,
                SignedActorType::Service,
                "integration",
                audience(),
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(answer.recipient_count, 40);
        assert!(
            recorded
                .0
                .lock()
                .unwrap()
                .iter()
                .all(|p| p.conversation_id == "2ACONV")
        );

        let (recorded, large, signer) = server(MAX_WAKE_RECIPIENTS + 1);
        let status = large
            .deliver(request(
                &signer,
                SignedActorType::Service,
                "integration",
                audience(),
            ))
            .await
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
        assert!(recorded.0.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn only_trusted_services_with_valid_packets_are_accepted() {
        let (recorded, server, signer) = server(0);
        for (actor_type, actor) in [
            (SignedActorType::User, "integration"),
            (SignedActorType::Service, "flare-api-gateway"),
        ] {
            let status = server
                .deliver(request(&signer, actor_type, actor, users(1)))
                .await
                .unwrap_err();
            assert_eq!(status.code(), tonic::Code::PermissionDenied, "{actor}");
        }
        let mut unsigned = request(&signer, SignedActorType::Service, "integration", users(1));
        unsigned.metadata_mut().remove("x-flare-ctx");
        assert_eq!(
            server.deliver(unsigned).await.unwrap_err().code(),
            tonic::Code::Unauthenticated
        );
        let edits: [fn(&mut DeliverRealtimeRequest); 6] = [
            |r| r.namespace = "flare.example".into(),
            |r| r.namespace = "Relation".into(),
            |r| r.packet_type.clear(),
            |r| r.payload = vec![0; MAX_PAYLOAD_BYTES + 1],
            |r| r.ttl_ms = 0,
            |r| r.audience = Some(users(MAX_WAKE_RECIPIENTS + 1)),
        ];
        for edit in edits {
            let mut bad = request(&signer, SignedActorType::Service, "integration", users(1));
            edit(bad.get_mut());
            assert_eq!(
                server.deliver(bad).await.unwrap_err().code(),
                tonic::Code::InvalidArgument
            );
        }
        let mut duplicate = request(&signer, SignedActorType::Service, "integration", users(1));
        duplicate.get_mut().audience = Some(Audience::Users(RealtimeUsers {
            user_ids: vec!["u1".into(), "u1".into()],
        }));
        assert_eq!(
            server.deliver(duplicate).await.unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
        assert!(recorded.0.lock().unwrap().is_empty());
    }
}
