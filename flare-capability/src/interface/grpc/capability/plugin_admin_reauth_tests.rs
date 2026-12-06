//! The plugin query entry of `PluginInvocationAdminService` on the gRPC request admin-gateway
//! forwards: a Staff reauthentication proof (`x-flare-staff-reauth`) reaches the plugin call only
//! as transport metadata, its absence forwards none, and a malformed or repeated one is refused as
//! UNAUTHENTICATED before any plugin is called.
use super::*;
use crate::application::handlers::command::admin_dispatch::tests::{Harness, READ, harness};
use crate::application::handlers::command::capability_dispatch::{
    CapabilityInvocationMetrics, DispatchLimits,
};
use crate::domain::ports::capability::{CapabilityDispatchRoute, DispatchRouteSource};
use crate::domain::ports::capability_audit::{CapabilityAuditLog, PolicyAuditEvent, StaffIntent};
use crate::infrastructure::adapters::capability::InMemoryCapabilityGrants;
use crate::test_support::staff_context_metadata_for_kid;
use flare_im_core_capability_core::plugin::staff_reauth::{
    MAX_STAFF_REAUTH_TOKEN_BYTES, STAFF_REAUTH_HEADER,
};
use std::time::Duration;
use tonic::Code;

const PROOF: &str = "header.payload.signature";

/// Evidence that is always written: the Postgres audit store stands outside these tests.
struct AcceptingAudit;

#[async_trait::async_trait]
impl CapabilityAuditLog for AcceptingAudit {
    async fn record_policy_event(&self, _: PolicyAuditEvent<'_>) {}
    async fn record_staff_intent(&self, _: StaffIntent<'_>) -> Result<(), String> {
        Ok(())
    }
    async fn record_staff_effect(
        &self,
        _: &str,
        _: &'static str,
        _: &str,
        _: &'static str,
    ) -> Result<(), String> {
        Ok(())
    }
}

struct NoRoutes;

#[async_trait::async_trait]
impl DispatchRouteSource for NoRoutes {
    async fn dispatch_routes(&self) -> Vec<Arc<dyn CapabilityDispatchRoute>> {
        Vec::new()
    }
}

/// The Capability service, Staff verified by the gateway key the signed context of
/// [`admin_query`] uses, plugins routed through the harness projection.
fn server(h: &Harness, verifier: SignedContextVerifier) -> CapabilityGrpcServer {
    let audit: Arc<dyn CapabilityAuditLog> = Arc::new(AcceptingAudit);
    CapabilityGrpcServer::new(
        Arc::new(CapabilityDispatchHandler::new(
            Arc::new(NoRoutes),
            h.routes.clone(),
            Arc::new(InMemoryCapabilityGrants::new()),
            None,
            DispatchLimits {
                max_payload_json_bytes: 64 * 1024,
                dispatch_timeout: Duration::from_secs(5),
                plugin_call_timeout: Duration::from_secs(2),
            },
            Arc::new(CapabilityInvocationMetrics::default()),
        )),
        Arc::new(PluginAdminHandler::new(
            h.routes.clone(),
            Some(audit),
            Duration::from_secs(2),
        )),
        None,
        Some(verifier),
    )
}

/// `Query` of `example.poll.list`, as admin-gateway forwards
/// it: the gateway-signed Staff context in `x-flare-ctx` plus one `x-flare-staff-reauth` entry
/// per element of `proofs`.
fn admin_query(proofs: &[&str]) -> (Request<PluginAdminCall>, SignedContextVerifier) {
    let (metadata, verifier) = staff_context_metadata_for_kid(
        flare_im_server_runtime::auth::kid::ADMIN_GATEWAY,
        "staff-7",
        READ,
        Some("ticket-42 spam cleanup"),
        "admin-req-1",
        Some("tenant-1"),
        None,
    );
    let mut request = Request::new(PluginAdminCall {
        plugin_id: "example.poll".into(),
        permission: "read".into(),
        operation: "example.poll.list".into(),
        input: None,
    });
    *request.metadata_mut() = metadata;
    for proof in proofs {
        request
            .metadata_mut()
            .append(STAFF_REAUTH_HEADER, proof.parse().unwrap());
    }
    (request, verifier)
}

/// The RPC as tonic hands it over.
async fn administer(
    server: &CapabilityGrpcServer,
    request: Request<PluginAdminCall>,
) -> Result<PluginAdminAnswer, Status> {
    server.query(request).await.map(Response::into_inner)
}

#[tokio::test]
async fn plugin_admin_rpc_forwards_the_staff_reauthentication_proof_to_the_plugin() {
    let h = harness().await;

    let (request, verifier) = admin_query(&[PROOF]);
    let capability = server(&h, verifier);
    let staff = capability.plugin_staff(&request).unwrap();
    assert_eq!(staff.reauthentication_proof(), Some(PROOF));
    assert!(!format!("{staff:?} {:?}", staff.ctx).contains(PROOF));
    let answer = administer(&capability, request).await.unwrap();
    assert_eq!(answer.success, Some(true));

    let calls = h.plugin.calls();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].operation, "example.poll.list");
    assert_eq!(calls[0].reauthentication_proof.as_deref(), Some(PROOF));
    assert!(!calls[0].payload.to_string().contains(PROOF));
    assert!(
        !calls[0]
            .metadata
            .values()
            .any(|value| value.contains(PROOF))
    );
    assert!(!calls[0].ticket.contains(PROOF));
}

#[tokio::test]
async fn plugin_admin_rpc_without_a_proof_forwards_none() {
    let h = harness().await;
    let (request, verifier) = admin_query(&[]);
    let capability = server(&h, verifier);
    assert_eq!(
        administer(&capability, request).await.unwrap().success,
        Some(true)
    );
    let calls = h.plugin.calls();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].reauthentication_proof, None);
}

#[tokio::test]
async fn plugin_admin_rpc_refuses_a_malformed_or_repeated_proof_before_the_plugin() {
    let h = harness().await;
    let oversized = format!("a.b.{}", "c".repeat(MAX_STAFF_REAUTH_TOKEN_BYTES));
    let refused: [&[&str]; 5] = [
        &[""],
        &["not-a-jwt"],
        &["a.b.c,d.e.f"],
        &[oversized.as_str()],
        &["a.b.c", "d.e.f"],
    ];
    for proofs in refused {
        let (request, verifier) = admin_query(proofs);
        let capability = server(&h, verifier);
        let status = administer(&capability, request).await.unwrap_err();
        assert_eq!(status.code(), Code::Unauthenticated, "{proofs:?}");
    }
    assert!(h.plugin.calls().is_empty());
}
