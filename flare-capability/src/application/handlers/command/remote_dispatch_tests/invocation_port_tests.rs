use super::*;
use crate::domain::ports::capability::{PluginRefusal, PluginReply};
use serde_json::json;

struct Scripted(PluginReply);
#[async_trait::async_trait]
impl PluginInvocationPort for Scripted {
    async fn invoke(&self, _: &PluginCall<'_>, _: Duration) -> Result<PluginReply> {
        Ok(self.0.clone())
    }
}

fn call(user_id: Option<&str>) -> PluginCall<'_> {
    PluginCall {
        grpc_authority: "http://127.0.0.1:1",
        plugin_id: "example.poll",
        operation: "example.poll.create",
        tenant_id: "app-a",
        user_id,
        request_id: "r1",
        trace_id: "",
        payload: Value::Null.into(),
        ticket: "ticket",
        reauthentication_proof: None,
    }
}

async fn answer(reply: PluginReply, user_id: Option<&str>) -> CapabilityDispatchResult {
    call_plugin(&Scripted(reply), call(user_id), Duration::from_secs(1))
        .await
        .unwrap()
}

#[tokio::test]
async fn each_reply_kind_becomes_the_same_dispatch_result() {
    let ok = answer(PluginReply::Completed(json!({"a": 1}).into()), Some("u1")).await;
    assert!(ok.success);
    assert_eq!(ok.data, json!({"a": 1}));
    assert_eq!(
        (ok.request_id.as_str(), ok.plugin_id.as_str()),
        ("r1", "example.poll")
    );

    let rejected = || PluginReply::Rejected {
        error_code: "POLL_CLOSED".into(),
        error_message: "closed".into(),
    };
    let staff = answer(rejected(), None).await;
    assert!(!staff.success);
    assert_eq!(staff.data["errorCode"], "POLL_CLOSED");
    assert_eq!(staff.data["errorMessage"], "closed");
    let member = answer(rejected(), Some("u1")).await;
    assert!(member.data.get("errorMessage").is_none());

    let refused = answer(
        PluginReply::Refused {
            refusal: PluginRefusal::FailedPrecondition,
            reason: "POLL_CLOSED".into(),
        },
        None,
    )
    .await;
    assert!(!refused.success);
    assert_eq!(refused.data["errorCode"], "POLL_CLOSED");
    assert!(refused.data.get("errorMessage").is_none());
    let platform_code = answer(
        PluginReply::Refused {
            refusal: PluginRefusal::InvalidArgument,
            reason: "PLUGIN_DISABLED".into(),
        },
        None,
    )
    .await;
    assert_eq!(platform_code.data["errorCode"], "PLUGIN_REJECTED");
}

#[test]
fn only_ticket_refusals_are_credential_refusals() {
    use PluginRefusal::*;
    for (refusal, credential) in [
        (InvalidArgument, false),
        (FailedPrecondition, false),
        (NotFound, false),
        (AlreadyExists, false),
        (PermissionDenied, true),
        (Unauthenticated, true),
        (Unimplemented, false),
    ] {
        let answer = plugin_answer(
            &call(None),
            PluginReply::Refused {
                refusal,
                reason: String::new(),
            },
        );
        assert_eq!(answer.is_credential_refusal(), credential, "{refusal:?}");
    }
}

/// A route book without a wired invocation fails closed instead of calling anything.
#[test]
fn an_unwired_route_book_refuses_plugin_calls() {
    assert!(matches!(
        PluginRouteBook::new().plugin_invocation(),
        Err(CapabilityError::System(_))
    ));
}
