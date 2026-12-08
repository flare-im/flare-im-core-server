use std::time::Duration;

use super::{
    APP, Arc, Call, Channel, EMPLOYEE, Router, SignedContextIdentity, SignedContextSigner,
    SignedContextVerifier, kid, pem_pair,
};
use flare_im_core_protocol_grpc::{
    CORE_MANAGEMENT_HTTP_AUDIENCE, CORE_MANAGEMENT_HTTP_PURPOSE, FILE_DESCRIPTOR_SET,
    flare::gateway::v1::route::Audience,
};
use flare_im_server_runtime::gateway::{
    AudienceConfig, Gateway as DescriptorGateway,
    admission::{Budget, BudgetConfig},
    auth::{Issuer, SignedStaffProvider},
    routes::{Routes, descriptor_digest},
};
const CAPABILITY_ADMIN_SERVICE: &str = "flare.capability.v1.CapabilityAdminService";
const HOOK_MANAGEMENT_SERVICE: &str = "flare.capability.v1.HookManagementService";
const ONLINE_ADMIN_SERVICE: &str = "flare.signaling.online.v1.OnlineAdminService";
const PUSH_ADMIN_SERVICE: &str = "flare.push.v1.PushAdminService";
const CONVERSATION_ADMIN_SERVICE: &str = "flare.conversation.v1.ConversationAdminService";

fn descriptor_routes() -> &'static Routes {
    static ROUTES: std::sync::LazyLock<Routes> = std::sync::LazyLock::new(|| {
        Routes::load(FILE_DESCRIPTOR_SET, descriptor_digest(FILE_DESCRIPTOR_SET))
            .unwrap()
            .for_services(&[
                CONVERSATION_ADMIN_SERVICE,
                PUSH_ADMIN_SERVICE,
                ONLINE_ADMIN_SERVICE,
                CAPABILITY_ADMIN_SERVICE,
                HOOK_MANAGEMENT_SERVICE,
            ])
    });
    &ROUTES
}

pub fn descriptor_permission(method: &str, path: &str) -> Option<String> {
    let path = path.split('?').next().unwrap();
    descriptor_routes()
        .find(&[Audience::Staff], &method.parse().unwrap(), path)
        .and_then(|(binding, captures)| binding.permission_for(&captures))
}

pub fn descriptor_write(method: &str, path: &str) -> bool {
    descriptor_routes()
        .find(
            &[Audience::Staff],
            &method.parse().unwrap(),
            path.split('?').next().unwrap(),
        )
        .is_some_and(|(binding, _)| {
            binding.options.kind()
                == flare_im_core_protocol_grpc::flare::gateway::v1::route::Kind::Command
        })
}

pub fn assert_descriptor_context(call: &Call, inbound: &str, permission: &str) {
    assert_eq!(call.signed_context.len(), 1);
    assert_ne!(call.signed_context[0], inbound);
    let staff = rpc_pair().1.verify(&call.signed_context[0]).unwrap();
    assert_eq!(staff.kid, kid::ADMIN_GATEWAY);
    assert_eq!(staff.actor_id, EMPLOYEE);
    assert_eq!(staff.app_id, APP);
    assert_eq!(staff.permission.as_deref(), Some(permission));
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

    pub(super) fn sign(
        &self,
        identity: &SignedContextIdentity,
        method: &str,
        path: &str,
    ) -> String {
        self.signer
            .sign_http(identity, method, path.split('?').next().unwrap())
            .unwrap()
    }

    pub(super) fn router(&self, channel: Channel, capability: bool) -> Router {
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
        )
        .unwrap();
        let budget = Budget::new(
            "management_reads",
            BudgetConfig {
                max_in_flight: 128,
                requests_per_second: 128,
                burst: 128,
                failure_threshold: 20,
                open_for: Duration::from_secs(2),
            },
        )
        .unwrap();
        let commands = Budget::new(
            "management_commands",
            BudgetConfig {
                max_in_flight: 128,
                requests_per_second: 128,
                burst: 128,
                failure_threshold: 20,
                open_for: Duration::from_secs(2),
            },
        )
        .unwrap();
        let capability_channel = if capability {
            channel.clone()
        } else {
            Channel::from_static("http://127.0.0.1:9").connect_lazy()
        };
        DescriptorGateway::new(
            descriptor_routes().clone(),
            [(
                Audience::Staff,
                AudienceConfig {
                    auth: Arc::new(auth),
                    signer: rpc_pair().0,
                    upstreams: [
                        (CONVERSATION_ADMIN_SERVICE.into(), channel.clone()),
                        (PUSH_ADMIN_SERVICE.into(), channel.clone()),
                        (ONLINE_ADMIN_SERVICE.into(), channel),
                        (CAPABILITY_ADMIN_SERVICE.into(), capability_channel.clone()),
                        (HOOK_MANAGEMENT_SERVICE.into(), capability_channel),
                    ]
                    .into(),
                    budgets: [
                        ("management_reads".into(), budget),
                        ("management_commands".into(), commands),
                    ]
                    .into(),
                },
            )]
            .into(),
            vec![],
        )
        .unwrap()
        .router()
    }
}
