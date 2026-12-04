use std::time::Duration;

use super::{
    APP, Arc, Call, Channel, CONVERSATIONS_READ, EMPLOYEE, Router, SignedContextIdentity,
    SignedContextSigner, SignedContextVerifier, kid, pem_pair,
};
use flare_grpc_proto::{
    CORE_MANAGEMENT_HTTP_AUDIENCE, CORE_MANAGEMENT_HTTP_PURPOSE, FILE_DESCRIPTOR_SET,
    flare::gateway::v1::route::Audience,
};
use flare_im_server_runtime_gateway::{
    AudienceConfig, Gateway as DescriptorGateway,
    admission::{Budget, BudgetConfig},
    auth::{Issuer, SignedStaffProvider},
    routes::{Routes, descriptor_digest},
};
const CONVERSATION_ADMIN_SERVICE: &str = "flare.conversation.v1.ConversationAdminService";

fn conversation_routes() -> &'static Routes {
    static ROUTES: std::sync::LazyLock<Routes> = std::sync::LazyLock::new(|| {
        Routes::load(FILE_DESCRIPTOR_SET, descriptor_digest(FILE_DESCRIPTOR_SET))
            .unwrap()
            .for_services(&[CONVERSATION_ADMIN_SERVICE])
    });
    &ROUTES
}

pub fn conversation_route(method: &str, path: &str) -> bool {
    let path = path.split('?').next().unwrap();
    conversation_routes()
        .find(&[Audience::Staff], &method.parse().unwrap(), path)
        .is_some()
}

pub fn assert_conversation_context(call: &Call, inbound: &str) {
    assert_eq!(call.signed_context.len(), 1);
    assert_ne!(call.signed_context[0], inbound);
    let staff = rpc_pair().1.verify(&call.signed_context[0]).unwrap();
    assert_eq!(staff.kid, kid::ADMIN_GATEWAY);
    assert_eq!(staff.actor_id, EMPLOYEE);
    assert_eq!(staff.app_id, APP);
    assert_eq!(staff.permission.as_deref(), Some(CONVERSATIONS_READ));
    assert!(call.authorization.is_empty());
    assert!(call.x_metadata.is_empty());
}

pub(super) fn rpc_pair() -> (SignedContextSigner, SignedContextVerifier) {
    SignedContextSigner::local_pair(&pem_pair(93).0, kid::ADMIN_GATEWAY).unwrap()
}

pub(super) struct DescriptorFixture {
    signer: SignedContextSigner,
    public_key: String,
}

impl DescriptorFixture {
    pub(super) fn new(seed: u8) -> Self {
        let (private, public_key) = pem_pair(seed.wrapping_add(19));
        let signer = SignedContextSigner::from_private_key(&private)
            .unwrap()
            .with_kid("test-staff")
            .unwrap()
            .with_scope(CORE_MANAGEMENT_HTTP_AUDIENCE, CORE_MANAGEMENT_HTTP_PURPOSE)
            .unwrap();
        Self { signer, public_key }
    }

    pub(super) fn sign(&self, identity: &SignedContextIdentity, method: &str, path: &str) -> String {
        self.signer.sign_http(identity, method, path.split('?').next().unwrap()).unwrap()
    }

    pub(super) fn router(&self, channel: Channel) -> Router {
        let auth = SignedStaffProvider::new(
            [Issuer {
                kid: "test-staff".into(),
                public_key: self.public_key.clone(),
                permission_prefixes: vec!["core:".into()],
                apps: [APP.to_owned()].into(),
                deployment_scope: false,
            }],
            CORE_MANAGEMENT_HTTP_AUDIENCE,
            CORE_MANAGEMENT_HTTP_PURPOSE,
        ).unwrap();
        let budget = Budget::new("management_reads", BudgetConfig {
            max_in_flight: 128,
            requests_per_second: 128,
            burst: 128,
            failure_threshold: 20,
            open_for: Duration::from_secs(2),
        }).unwrap();
        DescriptorGateway::new(
            conversation_routes().clone(),
            [(Audience::Staff, AudienceConfig {
                auth: Arc::new(auth),
                signer: rpc_pair().0,
                upstreams: [(CONVERSATION_ADMIN_SERVICE.into(), channel)].into(),
                budgets: [("management_reads".into(), budget)].into(),
            })].into(),
            vec![],
        ).unwrap().router()
    }

}
