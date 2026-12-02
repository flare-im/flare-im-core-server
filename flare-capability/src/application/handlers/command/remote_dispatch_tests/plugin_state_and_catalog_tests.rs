use super::*;
use crate::application::handlers::command::plugin_card::PluginCardPoster;
use crate::application::handlers::command::plugin_card::tests::{MemoryOutbox, ScriptedDelivery};
use crate::application::handlers::command::plugin_state::tests::{
    MemoryBindings, RecordingSink, poll_snapshot, publisher,
};
use crate::infrastructure::adapters::plugin_test_server::PluginServer;
use flare_im_core_service_kit::plugin_platform::{
    PLUGIN_CARD_UNBOUND, PLUGIN_MESSAGE_RECALLED, PLUGIN_PERMISSION_DENIED,
};
use serde_json::json;

/// No user grant anywhere: the installation projection authorizes.
fn poll_policy() -> Arc<InMemoryCapabilityGrants> {
    Arc::new(InMemoryCapabilityGrants::new())
}

fn poll_command(operation: &str, input: Value) -> CapabilityDispatchCommand {
    CapabilityDispatchCommand {
        capability_id: operation.into(),
        tenant_id: Some("app-a".into()),
        user_id: Some("u1".into()),
        conversation_id: Some("2-group".into()),
        payload: Some(input),
        request_id: Some("r1".into()),
        message_id: None,
    }
}

fn from_card(operation: &str, input: Value, message_id: &str) -> CapabilityDispatchCommand {
    CapabilityDispatchCommand {
        message_id: Some(message_id.into()),
        ..poll_command(operation, input)
    }
}

struct Harness {
    routes: Arc<PluginRouteBook>,
    plugin: PluginServer,
    reader: Arc<Projection>,
    bindings: Arc<MemoryBindings>,
    sink: Arc<RecordingSink>,
    delivery: Arc<ScriptedDelivery>,
}

fn poll_card(poll_id: &str) -> Value {
    json!({
        "pluginId": "example.poll", "contributionId": "example.poll.card", "schemaVersion": 1,
        "summary": "[Poll]", "payload": {"pollId": poll_id, "question": "Lunch?"}
    })
}

async fn harness() -> Harness {
    harness_answering(Arc::new(|operation, _| {
        let state = json!({"entity": "poll-1", "version": 2, "values": {"counts": [1, 0]}});
        Ok(match operation {
            // vote declares im.plugin.entity_state.publish; create does not.
            "example.poll.vote" => json!({"messageState": {"version": 1, "values": {"mySelection": [0]}}, "sharedState": state}),
            "example.poll.create" => json!({"pollId": "poll-9", "message": poll_card("poll-9"), "sharedState": state}),
            _ => json!({}),
        })
    }))
    .await
}

async fn harness_answering(
    respond: Arc<crate::infrastructure::adapters::plugin_test_server::Respond>,
) -> Harness {
    let plugin = PluginServer::start(respond).await;
    let reader = Arc::new(Projection(Mutex::new(Some(poll_snapshot(
        plugin.authority.clone(),
    )))));
    let bindings = Arc::new(MemoryBindings::default());
    let sink = Arc::new(RecordingSink::default());
    let delivery = Arc::new(ScriptedDelivery::accepting("m-posted"));
    let outbox = Arc::new(MemoryOutbox::default());
    let poster = PluginCardPoster::new(
        Some(delivery.clone()),
        Some(bindings.clone()),
        Some(outbox.clone()),
    )
    .without_backoff();
    let routes = Arc::new(
        PluginRouteBook::new().with_plugin_invocation(Arc::new(crate::infrastructure::adapters::plugin_invocation_grpc::PluginInvocationGrpcAdapter::default()))
            .with_runtime_authorization(
                reader.clone(),
                Some(Arc::new(
                    PluginCallSigner::new("call".into(), [29; 32]).unwrap(),
                )),
            )
            .with_state_publisher(Some(publisher(bindings.clone(), sink.clone())))
            .with_entity_bindings(Some(bindings.clone()))
            .with_card_posting(Some(Arc::new(poster)), Some(outbox)),
    );
    Harness {
        routes,
        plugin,
        reader,
        bindings,
        sink,
        delivery,
    }
}

async fn until(mut done: impl FnMut() -> bool) {
    for _ in 0..100 {
        if done() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn dispatch(
    h: &Harness,
    command: &CapabilityDispatchCommand,
) -> Result<CapabilityDispatchResult> {
    let ctx = identity(SignedActorType::User);
    let backend: Arc<dyn CapabilityPolicyBackend> = poll_policy();
    dispatch_remote(&ctx, command, &h.routes, &backend, Duration::from_secs(2)).await
}

#[tokio::test]
async fn a_call_result_shared_state_reaches_the_bound_card_of_its_conversation() {
    let h = harness().await;
    h.bindings
        .bind("app-a", "example.poll", "poll-1", "2-group", "m-1");
    let result = dispatch(
        &h,
        &from_card(
            "example.poll.vote",
            json!({"pollId": "poll-1", "selection": [0]}),
            "m-1",
        ),
    )
    .await
    .unwrap();
    // The result is returned unchanged; the publish runs behind it.
    assert!(result.success);
    assert_eq!(result.data["sharedState"]["version"], 2);
    until(|| !h.sink.versions().is_empty()).await;
    assert_eq!(h.sink.versions(), vec![2]);
    let (tenant, conversation, event) = h.sink.events.lock().unwrap()[0].clone();
    assert_eq!(
        (
            tenant.as_str(),
            conversation.as_str(),
            event.server_msg_id.as_str()
        ),
        ("app-a", "2-group", "m-1")
    );
    assert_eq!(event.values_json, r#"{"counts":[1,0]}"#);
}

#[tokio::test]
async fn card_actions_are_accepted_only_from_the_card_bound_to_the_entity() {
    let h = harness().await;
    h.bindings
        .bind("app-a", "example.poll", "poll-1", "2-group", "m-1");
    let vote = json!({"pollId": "poll-1", "selection": [0]});
    // No message, a forged copy, the real card seen from another conversation.
    for command in [
        poll_command("example.poll.vote", vote.clone()),
        from_card("example.poll.vote", vote.clone(), "m-forged"),
        CapabilityDispatchCommand {
            conversation_id: Some("2-other".into()),
            ..from_card("example.poll.vote", vote.clone(), "m-1")
        },
    ] {
        let result = dispatch(&h, &command).await;
        assert_eq!(
            plugin_code(&result),
            Some(PLUGIN_CARD_UNBOUND),
            "{command:?}"
        );
    }
    // An entity no card is bound to.
    let result = dispatch(
        &h,
        &from_card("example.poll.vote", json!({"pollId": "poll-2"}), "m-1"),
    )
    .await;
    assert_eq!(plugin_code(&result), Some(PLUGIN_CARD_UNBOUND));
    assert!(h.plugin.calls().is_empty(), "refused before the plugin");
    // The bound card itself.
    assert!(
        dispatch(&h, &from_card("example.poll.vote", vote, "m-1"))
            .await
            .unwrap()
            .success
    );
    assert_eq!(h.plugin.calls().len(), 1);
}

#[tokio::test]
async fn calls_naming_a_recalled_card_are_refused_before_the_plugin() {
    let h = harness().await;
    h.bindings
        .bind("app-a", "example.poll", "poll-1", "2-group", "m-1");
    h.bindings.recall("m-1");
    let result = dispatch(
        &h,
        &from_card(
            "example.poll.vote",
            json!({"pollId": "poll-1", "selection": [0]}),
            "m-1",
        ),
    )
    .await;
    assert_eq!(plugin_code(&result), Some(PLUGIN_MESSAGE_RECALLED));
    assert!(h.plugin.calls().is_empty());
    // Creating a new poll names no card and passes.
    assert!(
        dispatch(
            &h,
            &poll_command("example.poll.create", json!({"question": "Again?"}))
        )
        .await
        .unwrap()
        .success
    );
    assert_eq!(h.plugin.calls().len(), 1);
}

#[tokio::test]
async fn a_created_card_is_posted_by_the_platform_and_its_actions_work_at_once() {
    let h = harness().await;
    let result = dispatch(
        &h,
        &poll_command(
            "example.poll.create",
            json!({"question": "Lunch?", "commandId": "c-1"}),
        ),
    )
    .await
    .unwrap();
    assert!(result.success);
    assert!(result.data.get("message").is_none());
    assert_eq!(result.data["posted"]["serverMsgId"], "m-posted");
    assert_eq!(result.data["posted"]["conversationId"], "2-group");
    let posts = h.delivery.posts.lock().unwrap().clone();
    assert_eq!(posts.len(), 1);
    assert_eq!(posts[0].1.sender_id, "u1");
    assert_eq!(posts[0].1.conversation_id, "2-group");
    // Create does not declare entity state publishing: its sharedState is not fanned out.
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert!(h.sink.versions().is_empty());
    // The card is bound already: a vote from it reaches the plugin.
    assert!(
        dispatch(
            &h,
            &from_card(
                "example.poll.vote",
                json!({"pollId": "poll-9", "selection": [0]}),
                "m-posted"
            )
        )
        .await
        .unwrap()
        .success
    );
}

#[tokio::test]
async fn user_tickets_never_reach_admin_operations() {
    let h = harness().await;
    for operation in ["example.poll.list", "example.poll.remove"] {
        let result = dispatch(&h, &poll_command(operation, json!({}))).await;
        assert_eq!(
            plugin_code(&result),
            Some(PLUGIN_PERMISSION_DENIED),
            "{operation}"
        );
    }
    assert!(h.plugin.calls().is_empty());
}

#[tokio::test]
async fn the_client_catalog_keeps_console_pages_out_and_sends_visible_configuration_only() {
    let h = harness().await;
    let mut snapshot = poll_snapshot(h.plugin.authority.clone());
    snapshot.plugins[0].client_configuration = serde_json::from_value(
        json!({"maxOptions": 6, "allowAnonymous": true, "webhookSecret": "s3cret"}),
    )
    .unwrap();
    *h.reader.0.lock().unwrap() = Some(snapshot);
    let mut command = poll_command(
        flare_im_core_capability_core::plugin::ui::UI_CATALOG_OPERATION,
        catalog_payload(false),
    );
    command.conversation_id = None;
    let result = dispatch(&h, &command).await.unwrap();
    let text = result.data.to_string();
    assert!(!text.contains("\"admin\"") && !text.contains("example.poll.list"));
    assert!(!text.contains("s3cret") && !text.contains("webhookSecret"));
    let catalog: flare_im_core_capability_core::plugin::ui::UiCatalog =
        serde_json::from_value(result.data).unwrap();
    assert!(catalog.unavailable.is_empty());
    let plugin = &catalog.plugins[0];
    assert_eq!(
        Value::Object(plugin.configuration.clone()),
        json!({"maxOptions": 6, "allowAnonymous": true})
    );
    let kinds: Vec<_> = plugin
        .extensions
        .contributions
        .iter()
        .map(|c| c.id.as_str())
        .collect();
    assert_eq!(kinds, ["example.poll.card", "example.poll.create"]);
    // Admin operations are never offered to users; the card's own operations are.
    for admin in [
        "example.poll.list",
        "example.poll.inspect",
        "example.poll.end",
        "example.poll.remove",
    ] {
        assert!(!plugin.operations.contains(admin), "{admin}");
    }
    assert!(plugin.operations.contains("example.poll.details"));
    let card = &plugin.extensions.contributions[0];
    assert!(card.detail.is_some());
    assert_eq!(
        card.schema
            .actions
            .iter()
            .map(|a| a.id.as_str())
            .collect::<Vec<_>>(),
        ["vote", "close"]
    );
    card.schema.validate().unwrap();
}

/// The example poll with a second card (`example.poll.card2`) whose vote passes the poll as
/// `id` instead of `pollId`.
fn two_card_snapshot(
    authority: String,
) -> flare_im_core_capability_core::plugin::runtime::PluginRuntimeSnapshot {
    use crate::application::handlers::command::plugin_state::tests::POLL_MANIFEST;
    let mut raw: Value = serde_json::from_str(POLL_MANIFEST).unwrap();
    let mut second = raw["clientExtensions"]["contributions"][0].clone();
    second["id"] = json!("example.poll.card2");
    for action in second["schema"]["actions"].as_array_mut().unwrap() {
        if action.get("input").is_some() {
            action["input"] = json!({"id": "/pollId"});
        }
    }
    second.as_object_mut().unwrap().remove("detail");
    raw["clientExtensions"]["contributions"]
        .as_array_mut()
        .unwrap()
        .push(second);
    let mut snapshot = poll_snapshot(authority);
    snapshot.plugins[0] =
        with_manifest(&snapshot.plugins[0], &serde_json::to_string(&raw).unwrap());
    snapshot
}

/// The call's message is looked up first; the entity must be the bound one, read at
/// the input the bound card's own contribution uses, and no other entity input may name
/// another entity. A card operation without the entity, with a malformed one, or from another
/// plugin's card is refused before the plugin.
#[tokio::test]
async fn the_bound_card_decides_the_entity_not_the_input() {
    let h = harness().await;
    h.bindings
        .bind("app-a", "example.poll", "poll-1", "2-group", "m-1");
    h.bindings
        .bind("app-a", "example.other", "poll-2", "2-group", "m-other");
    for (case, input, message) in [
        ("entity missing", json!({"selection": [0]}), "m-1"),
        ("entity null", json!({"pollId": null}), "m-1"),
        ("entity malformed", json!({"pollId": "a b"}), "m-1"),
        (
            "entity an object",
            json!({"pollId": {"id": "poll-1"}}),
            "m-1",
        ),
        ("another entity", json!({"pollId": "poll-2"}), "m-1"),
        (
            "another plugin's card",
            json!({"pollId": "poll-2"}),
            "m-other",
        ),
    ] {
        let result = dispatch(&h, &from_card("example.poll.vote", input, message)).await;
        assert_eq!(plugin_code(&result), Some(PLUGIN_CARD_UNBOUND), "{case}");
    }
    assert!(h.plugin.calls().is_empty(), "refused before the plugin");
    // Bindings unavailable: refused, never let through.
    h.bindings
        .fail
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let result = dispatch(
        &h,
        &from_card("example.poll.vote", json!({"pollId": "poll-1"}), "m-1"),
    )
    .await;
    assert!(
        matches!(result, Err(CapabilityError::System(_))),
        "{result:?}"
    );
    assert!(h.plugin.calls().is_empty());
}

/// With two cards passing the entity under different input names, each card's call
/// is checked at its own contribution's input, and a call filling both with different
/// entities is refused.
#[tokio::test]
async fn each_card_names_its_entity_at_its_own_input() {
    let h = harness().await;
    *h.reader.0.lock().unwrap() = Some(two_card_snapshot(h.plugin.authority.clone()));
    h.bindings
        .bind("app-a", "example.poll", "poll-1", "2-group", "m-1");
    h.bindings.bind_through(
        "app-a",
        "example.poll",
        "example.poll.card2",
        "poll-2",
        "2-group",
        "m-2",
    );
    for (case, input, message) in [
        ("card2 read at pollId", json!({"pollId": "poll-2"}), "m-2"),
        (
            "a second entity input names another entity",
            json!({"pollId": "poll-1", "id": "poll-2"}),
            "m-1",
        ),
        ("card read at id", json!({"id": "poll-1"}), "m-1"),
    ] {
        let result = dispatch(&h, &from_card("example.poll.vote", input, message)).await;
        assert_eq!(plugin_code(&result), Some(PLUGIN_CARD_UNBOUND), "{case}");
    }
    assert!(h.plugin.calls().is_empty());
    for (input, message) in [
        (json!({"id": "poll-2", "selection": [0]}), "m-2"),
        (json!({"pollId": "poll-1", "id": "poll-1"}), "m-1"),
    ] {
        assert!(
            dispatch(&h, &from_card("example.poll.vote", input.clone(), message))
                .await
                .unwrap()
                .success,
            "{input}"
        );
    }
    assert_eq!(h.plugin.calls().len(), 2);
}

/// A plugin cannot answer a platform code (`PLUGIN_*`, `CAPABILITY_*`) — clients act
/// on those — whether it answers `ok: false` or a refusing gRPC status; its own codes pass.
#[tokio::test]
async fn plugins_cannot_answer_platform_codes() {
    for (answer, expected) in [
        ("PLUGIN_CARD_NOT_POSTED", "PLUGIN_REJECTED"),
        ("PLUGIN_DISABLED", "PLUGIN_REJECTED"),
        ("CAPABILITY_OUTCOME_UNKNOWN", "PLUGIN_REJECTED"),
        (
            "grpc:failed_precondition:PLUGIN_NOT_INSTALLED",
            "PLUGIN_REJECTED",
        ),
        (
            "grpc:permission_denied:CAPABILITY_RATE_LIMITED",
            "PLUGIN_REJECTED",
        ),
        ("POLL_CLOSED", "POLL_CLOSED"),
        ("grpc:failed_precondition:POLL_CLOSED", "POLL_CLOSED"),
        ("not a code", "PLUGIN_REJECTED"),
    ] {
        let h = harness_answering(Arc::new(move |_, _| Err(answer.to_owned()))).await;
        let result = dispatch(
            &h,
            &poll_command("example.poll.create", json!({"question": "Lunch?"})),
        )
        .await
        .unwrap();
        assert!(!result.success, "{answer}");
        assert_eq!(result.data["errorCode"], expected, "{answer}");
    }
}

/// The plugin call staff make: no user.
fn admin_call<'a>(h: &'a Harness, user_id: Option<&'a str>) -> PluginCall<'a> {
    PluginCall {
        grpc_authority: &h.plugin.authority,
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

/// A plugin's `error_message` comes back as written when it is 1 to 1024 bytes on an admin
/// call; its code keeps the code rules.
#[tokio::test]
async fn a_rejection_brings_back_the_plugins_message_as_written() {
    let written = r#"{"zh-CN":"x"}"#;
    let (longest, too_long) = ("x".repeat(1024), "x".repeat(1025));
    for (answer, code, message) in [
        (
            format!("POLL_CLOSED\n{written}"),
            "POLL_CLOSED",
            Some(written),
        ),
        (
            format!("PLUGIN_DISABLED\n{written}"),
            "PLUGIN_REJECTED",
            Some(written),
        ),
        (
            format!("POLL_CLOSED\n{longest}"),
            "POLL_CLOSED",
            Some(longest.as_str()),
        ),
        (format!("POLL_CLOSED\n{too_long}"), "POLL_CLOSED", None),
        ("POLL_CLOSED\n".to_owned(), "POLL_CLOSED", None),
        ("POLL_CLOSED".to_owned(), "POLL_CLOSED", None),
        // A refusing gRPC status carries no plugin text.
        (
            "grpc:failed_precondition:POLL_CLOSED".to_owned(),
            "POLL_CLOSED",
            None,
        ),
    ] {
        let h = harness_answering(Arc::new(move |_, _| Err(answer.clone()))).await;
        let result = call_plugin(
            &crate::infrastructure::adapters::plugin_invocation_grpc::PluginInvocationGrpcAdapter::default(),
            admin_call(&h, None),
            Duration::from_secs(2),
        )
        .await
        .unwrap();
        assert!(!result.success, "{code}");
        assert_eq!(result.data["errorCode"], code);
        assert_eq!(result.data["errorMessage"].as_str(), message, "{code}");
    }
}

/// Only staff read a plugin's explanation: a member's dispatch, and any call with a user,
/// brings back the code alone.
#[tokio::test]
async fn a_members_rejection_carries_no_plugin_message() {
    let written = r#"{"zh-CN":"x"}"#;
    let h = harness_answering(Arc::new(move |_, _| Err(format!("POLL_CLOSED\n{written}")))).await;
    let member = dispatch(
        &h,
        &poll_command("example.poll.create", json!({"question": "Lunch?"})),
    )
    .await
    .unwrap();
    let with_user = call_plugin(
        &crate::infrastructure::adapters::plugin_invocation_grpc::PluginInvocationGrpcAdapter::default(),
        admin_call(&h, Some("u1")),
        Duration::from_secs(2),
    )
    .await
    .unwrap();
    for result in [member, with_user] {
        assert!(!result.success);
        assert_eq!(result.data["errorCode"], "POLL_CLOSED");
        assert!(result.data.get("errorMessage").is_none());
    }
    let staff = call_plugin(
        &crate::infrastructure::adapters::plugin_invocation_grpc::PluginInvocationGrpcAdapter::default(),
        admin_call(&h, None),
        Duration::from_secs(2),
    )
    .await
    .unwrap();
    assert_eq!(staff.data["errorMessage"], written);
}
