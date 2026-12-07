use std::sync::atomic::{AtomicUsize, Ordering};

use flare_im_core_protocol_grpc_types::common::Message as ProtoMessage;
use flare_im_server_runtime::Context;
use flare_im_server_runtime::{ErrorCode, flare_err};

use super::*;
use crate::domain::aggregate::{DirectPush, DirectPushKind};

pub(crate) fn message_task(user_id: &str, server_id: &str) -> OnlineTask {
    let task = PushTask {
        user_id: user_id.to_string(),
        message_id: server_id.to_string(),
        conversation_id: "conv-1".to_string(),
        app_id: "app-1".to_string(),
        priority: 5,
        payload_kind: PushTaskPayloadKind::Message,
        // 在线任务不填按设备的字段（目标设备、合并键、处置等）。
        ..Default::default()
    };
    let push = MessagePush {
        messages: vec![ProtoMessage {
            server_id: server_id.to_string(),
            conversation_id: "conv-1".to_string(),
            ..Default::default()
        }],
        options: PushOptionsBlob::default(),
    };
    OnlineTask {
        ctx: Arc::new(Context::with_request_id(format!("req-{server_id}"))),
        retry_count: 0,
        payload: server_id.as_bytes().to_vec(),
        task,
        push: Ok(OnlinePush::Message {
            recipients: vec![user_id.to_string()],
            push,
        }),
    }
}

fn ack_task(user_id: &str, ack_id: &str) -> OnlineTask {
    let mut entry = message_task(user_id, ack_id);
    entry.task.payload_kind = PushTaskPayloadKind::Ack;
    entry.push = Ok(OnlinePush::Direct(DirectPush {
        kind: DirectPushKind::Ack,
        user_ids: vec![user_id.to_string()],
        encoded: Vec::new(),
    }));
    entry
}

fn server_ids(push: &MessagePush) -> Vec<String> {
    push.messages
        .iter()
        .map(|message| message.server_id.clone())
        .collect()
}

#[test]
fn build_message_groups_merges_non_contiguous_same_user_messages_in_order() {
    let entries = vec![
        message_task("bob", "m1"),
        message_task("alice", "m2"),
        message_task("bob", "m3"),
    ];
    let (groups, grouped) = build_message_groups(&entries);
    let bob = groups
        .iter()
        .find(|(key, _)| key.user_ids == vec!["bob".to_string()])
        .map(|(_, group)| group)
        .expect("bob group should exist");
    assert_eq!(grouped.len(), 3);
    assert_eq!(server_ids(&bob.push), vec!["m1", "m3"]);
}

#[test]
fn build_message_groups_keeps_different_users_separate() {
    let entries = vec![message_task("bob", "m1"), message_task("alice", "m2")];
    let (groups, grouped) = build_message_groups(&entries);
    assert_eq!(grouped.len(), 2);
    assert_eq!(groups.len(), 2);
    let mut users = groups
        .keys()
        .map(|key| key.user_ids[0].clone())
        .collect::<Vec<_>>();
    users.sort();
    assert_eq!(users, vec!["alice".to_string(), "bob".to_string()]);
    for group in groups.values() {
        assert_eq!(group.push.messages.len(), 1);
    }
}

#[test]
fn build_message_groups_never_merges_same_user_across_apps() {
    let app_a = message_task("same-user", "app-a-message");
    let mut app_b = message_task("same-user", "app-b-message");
    app_b.task.app_id = "app-2".to_string();
    let (groups, grouped) = build_message_groups(&[app_a, app_b]);
    assert_eq!(grouped.len(), 2);
    assert_eq!(groups.len(), 2);
    let mut grouped_messages = groups
        .into_iter()
        .map(|(key, group)| (key.app_id, group.push.messages[0].server_id.clone()))
        .collect::<Vec<_>>();
    grouped_messages.sort();
    assert_eq!(
        grouped_messages,
        vec![
            ("app-1".to_string(), "app-a-message".to_string()),
            ("app-2".to_string(), "app-b-message".to_string()),
        ]
    );
}

#[test]
fn build_message_groups_does_not_group_missing_app() {
    let mut missing = message_task("same-user", "message");
    missing.task.app_id.clear();
    let (groups, grouped) = build_message_groups(&[missing]);
    assert!(groups.is_empty());
    assert!(grouped.is_empty());
}

#[test]
fn build_message_groups_ignores_non_message_entries() {
    let mut entry = message_task("bob", "m1");
    entry.task.payload_kind = PushTaskPayloadKind::Event;
    let (groups, grouped) = build_message_groups(&[entry]);
    assert!(groups.is_empty());
    assert!(grouped.is_empty());
}

#[test]
fn build_message_groups_preserves_message_order_per_user() {
    let entries = vec![
        message_task("bob", "m1"),
        message_task("bob", "m2"),
        message_task("bob", "m3"),
    ];
    let (groups, _) = build_message_groups(&entries);
    let group = groups.values().next().expect("group should exist");
    assert_eq!(server_ids(&group.push), vec!["m1", "m2", "m3"]);
}

#[test]
fn ack_entry_positions_finds_ungrouped_ack_entries() {
    let entries = vec![
        message_task("bob", "m1"),
        ack_task("bob", "ack-1"),
        ack_task("alice", "ack-2"),
    ];
    let grouped = HashSet::from([0]);
    assert_eq!(ack_entry_positions(&entries, &grouped), vec![1, 2]);
}

/// 记录死信发布次数的假端口。
#[derive(Default)]
struct CountingDlq {
    sends: AtomicUsize,
}

#[async_trait::async_trait]
impl PushDeadLetterPort for CountingDlq {
    async fn publish(
        &self,
        _ctx: &Ctx,
        _key: Option<&str>,
        _payload: Vec<u8>,
    ) -> flare_im_server_runtime::error::Result<()> {
        self.sends.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

fn handler(
    router: Arc<flare_im_core_service_kit::gateway::GatewayRouter>,
    online: &str,
    dlq: Arc<CountingDlq>,
) -> OnlinePushCommandHandler {
    let online =
        crate::infrastructure::adapters::online_client_grpc::OnlineServiceClient::lazy(online);
    OnlinePushCommandHandler::new(
        Arc::new(GatewayPushExecutor::new(
            Arc::new(online),
            Arc::new(
                crate::infrastructure::adapters::gateway_delivery_grpc::GatewayRouterDelivery::new(
                    router,
                ),
            ),
        )),
        dlq,
    )
}

/// 停机、重启窗口里 Access Gateway 连不上（W6-S2 F4）：必须 Nack 交给 broker 重投，
/// 不能把推送送进 DLQ；网关明确拒绝的仍进 DLQ。
#[tokio::test]
async fn gateway_connection_failure_is_nacked_not_dead_lettered() {
    use flare_im_core_service_kit::gateway::{
        GatewayRouter, GatewayRouterConfig, GatewayRouterTrait,
    };
    let closed = {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        format!("http://{}", listener.local_addr().unwrap())
    };
    let router = GatewayRouter::new(GatewayRouterConfig {
        connection_timeout_ms: 1_000,
        static_fallback_endpoint: Some(closed.clone()),
        ..Default::default()
    });
    let gateway_error = router
        .route_push_notification("gw-1", Default::default())
        .await
        .expect_err("nothing listens on the gateway port");
    let dlq = Arc::new(CountingDlq::default());
    let handler = handler(router, &closed, dlq.clone());
    let entry = message_task("bob", "m1");

    let outcome = handler.settle(&entry, Err(gateway_error)).await.unwrap();
    assert_eq!(outcome, Settlement::Nack);
    assert_eq!(dlq.sends.load(Ordering::SeqCst), 0);

    let rejected = flare_err!(ErrorCode::InvalidParameter, "rejected by the gateway");
    let outcome = handler.settle(&entry, Err(rejected)).await.unwrap();
    assert_eq!(outcome, Settlement::Ack);
    assert_eq!(dlq.sends.load(Ordering::SeqCst), 1);
}

#[derive(Clone, Default)]
struct CapturedLogs(Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for CapturedLogs {
    fn write(&mut self, buffer: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buffer);
        Ok(buffer.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl CapturedLogs {
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.0.lock().unwrap()).into_owned()
    }
}

/// 被 NAK 过的推送重投后送达时记一行 INFO（W7-S2：以前只能证明它没进 DLQ）；首投送达不记。
/// 单条与按会话合并的批量两条路径都覆盖。
#[tokio::test]
async fn a_redelivered_push_that_succeeds_is_logged() {
    let captured = CapturedLogs::default();
    let writer = captured.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(move || writer.clone())
        .with_ansi(false)
        .with_max_level(tracing::Level::INFO)
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    let handler = handler(
        flare_im_core_service_kit::gateway::GatewayRouter::new(Default::default()),
        "http://127.0.0.1:9",
        Arc::new(CountingDlq::default()),
    );

    let first = message_task("bob", "m-first");
    assert_eq!(
        handler.settle(&first, Ok(())).await.unwrap(),
        Settlement::Ack
    );
    assert!(
        !captured.text().contains("after broker redelivery"),
        "{}",
        captured.text()
    );

    let mut redelivered = message_task("bob", "m-again");
    redelivered.retry_count = 4;
    assert_eq!(
        handler.settle(&redelivered, Ok(())).await.unwrap(),
        Settlement::Ack
    );
    let logs = captured.text();
    assert!(
        logs.contains("Push delivered after broker redelivery"),
        "{logs}"
    );
    assert!(logs.contains("retry_count=4"), "{logs}");
    assert!(logs.contains("message_id=m-again"), "{logs}");

    let mut grouped = message_task("alice", "m-group");
    grouped.retry_count = 2;
    let outcome = handler
        .settle_group(&[&first, &grouped], Ok(()))
        .await
        .unwrap();
    assert_eq!(outcome, Settlement::Ack);
    let logs = captured.text();
    assert!(logs.contains("message_id=m-group"), "{logs}");
    assert!(!logs.contains("message_id=m-first"), "{logs}");
}
