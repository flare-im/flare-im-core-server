use super::*;
use flare_im_core_contracts::domain::device_handoff::DeviceHandoffCause;

use crate::application::handlers::command::delivery_watch::testing::{
    WatchFixture, detached, device, fixture,
};
use crate::domain::aggregate::DeviceLinkState;
use crate::domain::aggregate::{AppState, Attention};
use async_trait::async_trait;
use flare_proto::common::EventType;
use flare_proto::common::event::Payload as EventPayload;
use std::sync::Mutex;

#[test]
fn resolved_conversations_evicts_oldest_when_capacity_exceeded() {
    let mut set = ResolvedConversations::new(2);
    set.insert("t1".to_string(), "a".to_string(), vec!["u1".to_string()]);
    set.insert("t1".to_string(), "b".to_string(), vec!["u2".to_string()]);
    assert!(set.get("t1", "a").is_some() && set.get("t1", "b").is_some());
    assert_eq!(set.get("t1", "a").unwrap().as_slice(), ["u1"]);
    set.insert("t1".to_string(), "c".to_string(), vec!["u3".to_string()]); // 越界 → 淘汰最旧的 "a"
    assert!(set.get("t1", "a").is_none(), "oldest evicted");
    assert!(set.get("t1", "b").is_some() && set.get("t1", "c").is_some());
    assert_eq!(set.order.len(), 2, "memory bounded at capacity");
    // 重复插入刷新参与者但不增长、不重复入队（LRU 顺序稳定）。
    set.insert("t1".to_string(), "b".to_string(), vec!["u2b".to_string()]);
    assert_eq!(set.order.len(), 2);
    assert_eq!(set.get("t1", "b").unwrap().as_slice(), ["u2b"]);
}

#[test]
fn resolved_member_snapshots_are_tenant_scoped() {
    let mut set = ResolvedConversations::new(2);
    set.insert("t1".into(), "same".into(), vec!["alice".into()]);
    set.insert("t2".into(), "same".into(), vec!["bob".into()]);
    assert_eq!(set.get("t1", "same").unwrap().as_slice(), ["alice"]);
    assert_eq!(set.get("t2", "same").unwrap().as_slice(), ["bob"]);
    assert!(set.get("t3", "same").is_none());
}

#[derive(Default)]
struct CapturingPushPort {
    payloads: Mutex<Vec<(i32, Vec<u8>)>>,
}

#[async_trait]
impl IPushPort for CapturingPushPort {
    async fn push_message_to_user(
        &self,
        _tx: &Ctx,
        _user_id: &str,
        _message: Vec<u8>,
    ) -> Result<()> {
        Ok(())
    }

    async fn push_message_to_connection(
        &self,
        _tx: &Ctx,
        _connection_id: &str,
        _message: Vec<u8>,
    ) -> Result<()> {
        Ok(())
    }

    async fn push_payload_to_connection(
        &self,
        _tx: &Ctx,
        _connection_id: &str,
        payload_type: i32,
        payload: Vec<u8>,
    ) -> Result<()> {
        self.payloads
            .lock()
            .expect("payload mutex poisoned")
            .push((payload_type, payload));
        Ok(())
    }

    async fn push_payload_to_user(
        &self,
        _tx: &Ctx,
        _user_id: &str,
        payload_type: i32,
        payload: Vec<u8>,
    ) -> Result<()> {
        self.payloads
            .lock()
            .expect("payload mutex poisoned")
            .push((payload_type, payload));
        Ok(())
    }

    async fn push_payload_to_connections(
        &self,
        _tx: &Ctx,
        connection_ids: &[String],
        payload_type: i32,
        payload: Vec<u8>,
    ) -> Result<(i32, i32)> {
        self.payloads
            .lock()
            .expect("payload mutex poisoned")
            .push((payload_type, payload));
        Ok((connection_ids.len() as i32, 0))
    }
}

struct StaticConnectionQuery {
    connections: Vec<ConnectionInfo>,
    /// 仍然存在的连接 id；空集合表示「全部存在」（兼容既有用例）。
    live: Option<std::collections::HashSet<String>>,
}

#[async_trait]
impl ConnectionQuery for StaticConnectionQuery {
    async fn query_user_connections(
        &self,
        _tx: &Ctx,
        _user_id: &str,
    ) -> Result<Vec<ConnectionInfo>> {
        Ok(self.connections.clone())
    }

    async fn list_user_connections(
        &self,
        _tx: &Ctx,
        _user_id: &str,
    ) -> Result<Vec<ConnectionInfo>> {
        Ok(self.connections.clone())
    }

    async fn connection_exists(&self, connection_id: &str) -> bool {
        match &self.live {
            Some(live) => live.contains(connection_id),
            None => true,
        }
    }
}

/// 记下要编码的事件批；编出的字节是它的 Debug 文本，只用来比对「写出去的是同一份」。
#[derive(Default)]
struct RecordingEncoder {
    batches: Mutex<Vec<EventBatch>>,
}

impl IDownlinkEncoder for RecordingEncoder {
    fn encode_messages(&self, messages: Vec<Message>) -> Vec<u8> {
        format!("{messages:?}").into_bytes()
    }

    fn encode_event_batch(&self, batch: EventBatch) -> Vec<u8> {
        let bytes = format!("{batch:?}").into_bytes();
        self.batches.lock().unwrap().push(batch);
        bytes
    }
}

fn test_encoder() -> Arc<RecordingEncoder> {
    Arc::new(RecordingEncoder::default())
}

#[tokio::test]
async fn push_event_envelope_sets_window_and_delivery_contract() {
    let encoder = test_encoder();
    let push_port = Arc::new(CapturingPushPort::default());
    let connection_query = Arc::new(StaticConnectionQuery {
        live: None,
        connections: vec![
            ConnectionInfo::new(
                "conn-1".to_string(),
                "u1".to_string(),
                "t1".to_string(),
                "dev-1".to_string(),
            )
            .with_platform("ios".to_string()),
        ],
    });
    let service = PushDomainService::new(
        push_port.clone(),
        connection_query,
        Arc::new(crate::application::handlers::ConversationSubscriptionRegistry::new()),
        Arc::new(
            crate::infrastructure::adapters::ConversationReadGrpcPool::new(
                crate::infrastructure::adapters::connection_context::test_support::test_signer(),
                Default::default(),
            ),
        ),
        Arc::new(flare_im_core_service_kit::metrics::AccessGatewayMetrics::new()),
        detached(),
        encoder.clone(),
    );
    let ctx: Ctx = Arc::new(flare_im_server_runtime::Context::root().with_tenant_id("t1"));
    let user_ids = vec!["u1".to_string()];
    let event = Event {
        conversation_id: "c1".to_string(),
        conversation_seq: 42,
        ..Default::default()
    };

    let result = service
        .push_event_envelope_to_users(
            &ctx,
            EventEnvelopePushRequest {
                user_ids: &user_ids,
                events: vec![event],
                options: &ConnectionFilter::default(),
                window_id: "window-1",
                conversation_id: "",
                max_conversation_seq: 0,
                delivery_mode: 0,
                inline_events_truncated: false,
            },
        )
        .await
        .expect("push should succeed");

    assert_eq!(result, vec![("u1".to_string(), 1, 0, 0)]);
    let payloads = push_port.payloads.lock().expect("payload mutex poisoned");
    assert_eq!(payloads.len(), 1);
    assert_eq!(
        payloads[0].0,
        flare_im_transport::protocol::payload_command::Type::Message as i32
    );
    let batches = encoder.batches.lock().unwrap();
    let [batch] = batches.as_slice() else {
        panic!("expected one event batch, got {batches:?}");
    };
    assert_eq!(payloads[0].1, format!("{batch:?}").into_bytes());
    assert_eq!(batch.window_id, "window-1");
    assert_eq!(batch.conversation_id, "c1");
    assert_eq!(batch.min_conversation_seq, 42);
    assert_eq!(batch.max_conversation_seq, 42);
    assert_eq!(batch.delivery_mode, EventDeliveryMode::PingWithInline);
    assert!(!batch.inline_events_truncated);
}

/// 按用户推送时上下文缺租户（含空白）即 `PERMISSION_DENIED`，不查连接、不投递，也不再按
/// 租户 "0" 记推送指标（W12-T）；以前这里照常投递，指标记在租户 "0" 名下。
#[tokio::test]
async fn push_to_users_without_a_context_tenant_is_rejected_not_counted_as_tenant_zero() {
    let push_port = Arc::new(CapturingPushPort::default());
    let connection_query = Arc::new(StaticConnectionQuery {
        live: None,
        connections: vec![ConnectionInfo::new(
            "conn-1".to_string(),
            "u1".to_string(),
            "t1".to_string(),
            "dev-1".to_string(),
        )],
    });
    let service = PushDomainService::new(
        push_port.clone(),
        connection_query,
        Arc::new(crate::application::handlers::ConversationSubscriptionRegistry::new()),
        Arc::new(
            crate::infrastructure::adapters::ConversationReadGrpcPool::new(
                crate::infrastructure::adapters::connection_context::test_support::test_signer(),
                Default::default(),
            ),
        ),
        Arc::new(flare_im_core_service_kit::metrics::AccessGatewayMetrics::new()),
        detached(),
        test_encoder(),
    );
    let user_ids = vec!["u1".to_string()];
    for ctx in [
        flare_im_server_runtime::Context::root(),
        flare_im_server_runtime::Context::root().with_tenant_id("  "),
    ] {
        let ctx: Ctx = Arc::new(ctx);
        let error = service
            .push_event_envelope_to_users(
                &ctx,
                EventEnvelopePushRequest {
                    user_ids: &user_ids,
                    events: vec![Event {
                        conversation_id: "c1".to_string(),
                        conversation_seq: 1,
                        ..Default::default()
                    }],
                    options: &ConnectionFilter::default(),
                    window_id: "window-1",
                    conversation_id: "",
                    max_conversation_seq: 0,
                    delivery_mode: 0,
                    inline_events_truncated: false,
                },
            )
            .await
            .expect_err("no tenant, no push");
        assert_eq!(error.code(), Some(ErrorCode::PermissionDenied), "{error}");
        assert!(error.reason().contains("tenant required"), "{error}");
    }
    assert!(
        push_port
            .payloads
            .lock()
            .expect("payload mutex poisoned")
            .is_empty(),
        "nothing may be delivered without a tenant"
    );
}

#[tokio::test]
async fn conversation_delivery_prunes_subscriptions_of_gone_connections() {
    // 订阅表只增不减：连接断开后下一次投递会把它重新 join 回来，而断开事件已经过去，
    // 于是每条消息都要为幽灵做一次无效扇出，且 push 层对解析不到的连接既不计成功
    // 也不计失败——计数对不上还看不出来。投递必须就地把它们摘掉。
    let push_port = Arc::new(CapturingPushPort::default());
    let subscriptions =
        Arc::new(crate::application::handlers::ConversationSubscriptionRegistry::new());
    subscriptions.join("t1", "c1", "conn-live");
    subscriptions.join("t1", "c1", "conn-ghost-1");
    subscriptions.join("t1", "c1", "conn-ghost-2");
    let connection_query = Arc::new(StaticConnectionQuery {
        connections: Vec::new(),
        live: Some(std::collections::HashSet::from(["conn-live".to_string()])),
    });
    let service = PushDomainService::new(
        push_port.clone(),
        connection_query,
        subscriptions.clone(),
        Arc::new(
            crate::infrastructure::adapters::ConversationReadGrpcPool::new(
                crate::infrastructure::adapters::connection_context::test_support::test_signer(),
                Default::default(),
            ),
        ),
        Arc::new(flare_im_core_service_kit::metrics::AccessGatewayMetrics::new()),
        detached(),
        test_encoder(),
    );
    let ctx: Ctx = Arc::new(flare_im_server_runtime::Context::root());

    let _ = &ctx;
    let (live, pruned) = service.live_subscribers("t1", "c1").await;

    assert_eq!(
        live,
        vec!["conn-live".to_string()],
        "只应投给仍然存在的那条连接"
    );
    assert_eq!(pruned, 2, "两条幽灵连接必须被计入摘除数，让日志计数对得上");
    assert_eq!(
        subscriptions.local_subscribers("t1", "c1"),
        vec!["conn-live".to_string()],
        "已经不存在的连接必须从订阅表摘掉，否则每条消息都要为它白跑一次"
    );
}

#[test]
fn build_event_batch_rejects_mixed_conversation_ids() {
    let events = vec![
        Event {
            conversation_id: "c1".to_string(),
            conversation_seq: 1,
            ..Default::default()
        },
        Event {
            conversation_id: "c2".to_string(),
            conversation_seq: 2,
            ..Default::default()
        },
    ];

    let error = PushDomainService::build_event_batch(events, "window-1", "", 0, 0, false)
        .expect_err("mixed conversations must be rejected");

    assert!(error.to_string().contains("mixed conversation_id"));
}

#[test]
fn build_event_batch_supports_pure_ping() {
    let batch = PushDomainService::build_event_batch(
        vec![],
        "window-1",
        "c1",
        99,
        EventDeliveryMode::Ping as i32,
        true,
    )
    .expect("pure ping should be valid");

    assert!(batch.events.is_empty());
    assert_eq!(batch.conversation_id, "c1");
    assert_eq!(batch.max_conversation_seq, 99);
    assert_eq!(batch.delivery_mode, EventDeliveryMode::Ping);
    assert!(batch.inline_events_truncated);
}

// ── 权威成员读取与订阅收口 ────────────────────────────────────────────────
// 不等待 TTL、不依赖通知消息，也不把旧连接订阅当作成员授权。

/// 可改写的成员名单，记录被查询的次数。
#[derive(Default)]
struct FakeParticipants {
    members: Mutex<std::collections::HashMap<ConversationCacheKey, Vec<String>>>,
    calls: std::sync::atomic::AtomicUsize,
    failing: std::sync::atomic::AtomicBool,
}

impl FakeParticipants {
    fn set(&self, conversation_id: &str, members: &[&str]) {
        self.set_for_tenant("t1", conversation_id, members);
    }

    fn set_for_tenant(&self, tenant_id: &str, conversation_id: &str, members: &[&str]) {
        self.members.lock().expect("members mutex poisoned").insert(
            (tenant_id.to_string(), conversation_id.to_string()),
            members.iter().map(|m| m.to_string()).collect(),
        );
    }

    fn calls(&self) -> usize {
        self.calls.load(std::sync::atomic::Ordering::SeqCst)
    }
}

#[async_trait]
impl ConversationParticipantSource for FakeParticipants {
    async fn list_participants(&self, tx: &Ctx, conversation_id: &str) -> Result<Vec<String>> {
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if self.failing.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(ErrorBuilder::new(
                ErrorCode::ServiceUnavailable,
                "authoritative member source unavailable",
            )
            .build_error());
        }
        Ok(self
            .members
            .lock()
            .expect("members mutex poisoned")
            .get(&(
                tx.tenant_id().unwrap_or_default().to_string(),
                conversation_id.to_string(),
            ))
            .cloned()
            .unwrap_or_default())
    }
}

/// 每个用户在本节点的连接；`failing` 里的用户查询报错。
struct LateSubscriptionJoin {
    subscriptions: Arc<crate::application::handlers::ConversationSubscriptionRegistry>,
    tenant: String,
    conversation: String,
    connection: String,
}

#[derive(Default)]
struct UserConnections {
    by_user: std::collections::HashMap<(String, String), Vec<String>>,
    failing: Mutex<std::collections::HashSet<String>>,
    late_join: Mutex<Option<LateSubscriptionJoin>>,
}

impl UserConnections {
    fn with(pairs: &[(&str, &str)]) -> Self {
        let pairs: Vec<(&str, &str, &str)> = pairs
            .iter()
            .map(|(user, connection)| ("t1", *user, *connection))
            .collect();
        Self::with_tenants(&pairs)
    }

    fn with_tenants(pairs: &[(&str, &str, &str)]) -> Self {
        let mut by_user = std::collections::HashMap::<(String, String), Vec<String>>::new();
        for (tenant, user, connection) in pairs {
            by_user
                .entry((tenant.to_string(), user.to_string()))
                .or_default()
                .push(connection.to_string());
        }
        Self {
            by_user,
            failing: Mutex::default(),
            late_join: Mutex::default(),
        }
    }
}

#[async_trait]
impl ConnectionQuery for UserConnections {
    async fn query_user_connections(
        &self,
        _tx: &Ctx,
        _user_id: &str,
    ) -> Result<Vec<ConnectionInfo>> {
        Ok(Vec::new())
    }

    async fn list_user_connections(
        &self,
        _tx: &Ctx,
        _user_id: &str,
    ) -> Result<Vec<ConnectionInfo>> {
        Ok(Vec::new())
    }

    async fn list_user_connection_ids(&self, tx: &Ctx, user_id: &str) -> Result<Vec<String>> {
        if let Some(join) = self.late_join.lock().expect("late join mutex").take() {
            // A concurrent eager-subscribe joins after the reconciliation baseline.
            join.subscriptions
                .join(&join.tenant, &join.conversation, &join.connection);
        }
        if self
            .failing
            .lock()
            .expect("failing mutex poisoned")
            .contains(user_id)
        {
            return Err(
                ErrorBuilder::new(ErrorCode::ServiceUnavailable, "connection table down")
                    .build_error(),
            );
        }
        Ok(self
            .by_user
            .get(&(
                tx.tenant_id().unwrap_or_default().to_string(),
                user_id.to_string(),
            ))
            .cloned()
            .unwrap_or_default())
    }

    async fn connection_exists(&self, _connection_id: &str) -> bool {
        true
    }
}

/// 记录每次会话级投递实际扇到的连接。
#[derive(Default)]
struct RecordingPushPort {
    deliveries: Mutex<Vec<Vec<String>>>,
}

impl RecordingPushPort {
    fn last(&self) -> Vec<String> {
        self.deliveries
            .lock()
            .expect("deliveries mutex poisoned")
            .last()
            .cloned()
            .unwrap_or_default()
    }
}

#[async_trait]
impl IPushPort for RecordingPushPort {
    async fn push_message_to_user(
        &self,
        _tx: &Ctx,
        _user_id: &str,
        _message: Vec<u8>,
    ) -> Result<()> {
        Ok(())
    }

    async fn push_message_to_connection(
        &self,
        _tx: &Ctx,
        _connection_id: &str,
        _message: Vec<u8>,
    ) -> Result<()> {
        Ok(())
    }

    async fn push_payload_to_connection(
        &self,
        _tx: &Ctx,
        _connection_id: &str,
        _payload_type: i32,
        _payload: Vec<u8>,
    ) -> Result<()> {
        Ok(())
    }

    async fn push_payload_to_user(
        &self,
        _tx: &Ctx,
        _user_id: &str,
        _payload_type: i32,
        _payload: Vec<u8>,
    ) -> Result<()> {
        Ok(())
    }

    async fn push_payload_to_connections(
        &self,
        _tx: &Ctx,
        connection_ids: &[String],
        _payload_type: i32,
        _payload: Vec<u8>,
    ) -> Result<(i32, i32)> {
        let mut delivered = connection_ids.to_vec();
        delivered.sort();
        self.deliveries
            .lock()
            .expect("deliveries mutex poisoned")
            .push(delivered);
        Ok((connection_ids.len() as i32, 0))
    }
}

/// Connections keyed by `(tenant, user)`, answered for the context's tenant only.
struct TenantConnections(Vec<ConnectionInfo>);

#[async_trait]
impl ConnectionQuery for TenantConnections {
    async fn query_user_connections(&self, tx: &Ctx, user_id: &str) -> Result<Vec<ConnectionInfo>> {
        Ok(self
            .0
            .iter()
            .filter(|c| Some(c.tenant_id.as_str()) == tx.tenant_id() && c.user_id == user_id)
            .cloned()
            .collect())
    }

    async fn list_user_connections(&self, tx: &Ctx, user_id: &str) -> Result<Vec<ConnectionInfo>> {
        self.query_user_connections(tx, user_id).await
    }

    async fn connection_exists(&self, _connection_id: &str) -> bool {
        true
    }
}

/// The packet reaches every connection of each listed user in the producer's tenant, as one
/// `DataPacket.capability`; the same user id in another tenant receives nothing, and a user
/// with no connection on this node is skipped.
#[tokio::test]
async fn capability_push_reaches_the_users_connections_in_its_tenant_only() {
    let connection = |id: &str, user: &str, tenant: &str| {
        ConnectionInfo::new(id.into(), user.into(), tenant.into(), format!("dev-{id}"))
    };
    let push = Arc::new(RecordingPushPort::default());
    let service = PushDomainService::new(
        push.clone(),
        Arc::new(TenantConnections(vec![
            connection("c1", "u1", "t1"),
            connection("c2", "u1", "t1"),
            connection("x1", "u1", "t2"),
            connection("x2", "u2", "t2"),
        ])),
        Arc::new(crate::application::handlers::ConversationSubscriptionRegistry::new()),
        Arc::new(
            crate::infrastructure::adapters::ConversationReadGrpcPool::new(
                crate::infrastructure::adapters::connection_context::test_support::test_signer(),
                Default::default(),
            ),
        ),
        Arc::new(flare_im_core_service_kit::metrics::AccessGatewayMetrics::new()),
        detached(),
        test_encoder(),
    );
    let packet = br#"capability packet"#.to_vec();
    let ctx: Ctx = Arc::new(flare_im_server_runtime::Context::root().with_tenant_id("t1"));
    let rows = service
        .push_capability_to_users(
            &ctx,
            &["u1".to_string(), "u2".to_string()],
            "plugin.call",
            packet.clone(),
            &ConnectionFilter::default(),
        )
        .await
        .unwrap();
    let mut rows = rows;
    rows.sort();
    assert_eq!(
        rows,
        vec![("u1".to_string(), 2, 0), ("u2".to_string(), 0, 0)]
    );
    let deliveries = push.deliveries.lock().unwrap().clone();
    assert_eq!(deliveries, vec![vec!["c1".to_string(), "c2".to_string()]]);

    // No tenant: refused before any connection is looked up.
    let bare: Ctx = Arc::new(flare_im_server_runtime::Context::root());
    assert!(
        service
            .push_capability_to_users(
                &bare,
                &["u1".to_string()],
                "plugin.call",
                packet,
                &ConnectionFilter::default(),
            )
            .await
            .is_err()
    );
}

#[tokio::test]
async fn capability_push_writes_one_data_packet() {
    let push = Arc::new(CapturingPushPort::default());
    let service = PushDomainService::new(
        push.clone(),
        Arc::new(TenantConnections(vec![ConnectionInfo::new(
            "c1".into(),
            "u1".into(),
            "t1".into(),
            "dev-1".into(),
        )])),
        Arc::new(crate::application::handlers::ConversationSubscriptionRegistry::new()),
        Arc::new(
            crate::infrastructure::adapters::ConversationReadGrpcPool::new(
                crate::infrastructure::adapters::connection_context::test_support::test_signer(),
                Default::default(),
            ),
        ),
        Arc::new(flare_im_core_service_kit::metrics::AccessGatewayMetrics::new()),
        detached(),
        test_encoder(),
    );
    let packet = b"capability data packet".to_vec();
    let ctx: Ctx = Arc::new(flare_im_server_runtime::Context::root().with_tenant_id("t1"));
    service
        .push_capability_to_users(
            &ctx,
            &["u1".to_string()],
            "plugin.call",
            packet.clone(),
            &ConnectionFilter::default(),
        )
        .await
        .unwrap();
    let payloads = push.payloads.lock().unwrap().clone();
    assert_eq!(payloads.len(), 1);
    assert_eq!(
        payloads[0].0,
        flare_im_transport::protocol::payload_command::Type::Data as i32
    );
    assert_eq!(
        payloads[0].1, packet,
        "the DATA payload is written as given"
    );
}

struct MemberHarness {
    service: PushDomainService,
    participants: Arc<FakeParticipants>,
    connections: Arc<UserConnections>,
    subscriptions: Arc<crate::application::handlers::ConversationSubscriptionRegistry>,
    push: Arc<RecordingPushPort>,
    /// 送达确认跟踪及其记录下来的交接。
    delivery: WatchFixture,
}

impl MemberHarness {
    fn new(connections: UserConnections, ttl: std::time::Duration) -> Self {
        let participants = Arc::new(FakeParticipants::default());
        let connections = Arc::new(connections);
        let subscriptions =
            Arc::new(crate::application::handlers::ConversationSubscriptionRegistry::new());
        let push = Arc::new(RecordingPushPort::default());
        let delivery = fixture(Default::default());
        let service = PushDomainService::new(
            push.clone(),
            connections.clone(),
            subscriptions.clone(),
            participants.clone(),
            Arc::new(flare_im_core_service_kit::metrics::AccessGatewayMetrics::new()),
            delivery.watch.clone(),
            test_encoder(),
        )
        .with_participants_ttl(ttl, ttl);
        Self {
            service,
            participants,
            connections,
            subscriptions,
            push,
            delivery,
        }
    }

    async fn deliver(&self, conversation_id: &str) -> Vec<String> {
        self.deliver_for_tenant("t1", conversation_id).await
    }

    async fn deliver_group_message(&self, conversation_id: &str, system: bool) -> Vec<String> {
        use flare_proto::common::{
            ConversationType, MessageContent, MessageSource, SystemContent, TextContent,
            message_content::Content,
        };
        let message = Message {
            conversation_id: conversation_id.into(),
            conversation_type: ConversationType::Group as i32,
            source: if system {
                MessageSource::System
            } else {
                MessageSource::User
            } as i32,
            content: Some(MessageContent {
                content: Some(if system {
                    Content::System(SystemContent {
                        event_kind: "group.member_kicked".into(),
                        body: "member removed".into(),
                        ..Default::default()
                    })
                } else {
                    Content::Text(TextContent {
                        text: "ordinary group message".into(),
                        ..Default::default()
                    })
                }),
            }),
            ..Default::default()
        };
        let ctx = Arc::new(flare_im_server_runtime::Context::root().with_tenant_id("t1"));
        let before = self.push.deliveries.lock().expect("deliveries mutex").len();
        self.service
            .push_message_to_conversation(&ctx, conversation_id, vec![message])
            .await
            .expect("group message delivery");
        if self.push.deliveries.lock().expect("deliveries mutex").len() == before {
            Vec::new()
        } else {
            self.push.last()
        }
    }

    async fn deliver_for_tenant(&self, tenant_id: &str, conversation_id: &str) -> Vec<String> {
        let ctx: Ctx = Arc::new(flare_im_server_runtime::Context::root().with_tenant_id(tenant_id));
        let before = self.push.deliveries.lock().expect("mutex").len();
        self.service
            .deliver_to_conversation(&ctx, conversation_id, 1, b"payload", &[])
            .await
            .expect("deliver");
        if self.push.deliveries.lock().expect("mutex").len() == before {
            return Vec::new();
        }
        self.push.last()
    }
}

#[tokio::test]
async fn same_conversation_id_in_two_tenants_never_reuses_members_or_subscribers() {
    let h = MemberHarness::new(
        UserConnections::with_tenants(&[("t1", "alice", "c-alice"), ("t2", "bob", "c-bob")]),
        std::time::Duration::from_secs(3600),
    );
    h.participants.set_for_tenant("t1", "same", &["alice"]);
    h.participants.set_for_tenant("t2", "same", &["bob"]);
    assert_eq!(h.deliver_for_tenant("t1", "same").await, ["c-alice"]);
    assert_eq!(h.deliver_for_tenant("t2", "same").await, ["c-bob"]);
    assert_eq!(
        h.participants.calls(),
        2,
        "each tenant resolves its own member list"
    );
    assert_eq!(h.subscriptions.local_subscribers("t1", "same"), ["c-alice"]);
    assert_eq!(h.subscriptions.local_subscribers("t2", "same"), ["c-bob"]);
}

#[tokio::test]
async fn large_group_authorization_is_never_throttled_or_shared_between_tenants() {
    let h = MemberHarness::new(
        UserConnections::default(),
        std::time::Duration::from_secs(3600),
    );
    let members = vec!["member"; LARGE_GROUP_THRESHOLD];
    h.participants.set_for_tenant("t1", "same", &members);
    h.participants.set_for_tenant("t2", "same", &members);
    h.deliver_for_tenant("t1", "same").await;
    h.deliver_for_tenant("t2", "same").await;
    h.deliver_for_tenant("t1", "same").await;
    h.deliver_for_tenant("t2", "same").await;
    assert_eq!(h.participants.calls(), 4);
}

// 建群时推送第一条系统消息，名单里只有群主；之后在线的 bob 被拉进群。
#[tokio::test]
async fn a_member_added_while_online_is_reached_without_waiting_for_ttl() {
    let h = MemberHarness::new(
        UserConnections::with(&[("owner", "c-owner"), ("bob", "c-bob")]),
        std::time::Duration::from_secs(3600),
    );
    h.participants.set("g1", &["owner"]);
    assert_eq!(h.deliver("g1").await, ["c-owner"]);

    h.participants.set("g1", &["owner", "bob"]);
    assert_eq!(h.deliver("g1").await, ["c-bob", "c-owner"]);
}

#[tokio::test]
async fn a_fresh_member_read_is_required_even_with_a_long_snapshot_ttl() {
    let h = MemberHarness::new(
        UserConnections::with(&[("owner", "c-owner"), ("bob", "c-bob")]),
        std::time::Duration::from_secs(3600),
    );
    h.participants.set("g1", &["owner"]);
    h.deliver("g1").await;
    h.participants.set("g1", &["owner", "bob"]);
    assert_eq!(h.deliver("g1").await, ["c-bob", "c-owner"]);
    assert_eq!(h.participants.calls(), 2);
}

#[tokio::test]
async fn a_member_removed_while_online_stops_receiving() {
    let h = MemberHarness::new(
        UserConnections::with(&[("owner", "c-owner"), ("bob", "c-bob")]),
        std::time::Duration::from_secs(3600),
    );
    h.participants.set("g1", &["owner", "bob"]);
    assert_eq!(h.deliver("g1").await, ["c-bob", "c-owner"]);

    h.participants.set("g1", &["owner"]);
    assert_eq!(h.deliver("g1").await, ["c-owner"]);
    assert!(
        !h.subscriptions
            .local_subscribers("t1", "g1")
            .contains(&"c-bob".to_string())
    );
}

// 查询失败不误摘有效成员，但也绝不能沿旧订阅投递。
#[tokio::test]
async fn a_failed_connection_lookup_never_unsubscribes_anyone() {
    let h = MemberHarness::new(
        UserConnections::with(&[("owner", "c-owner"), ("bob", "c-bob")]),
        std::time::Duration::from_secs(3600),
    );
    h.participants.set("g1", &["owner", "bob"]);
    h.deliver("g1").await;

    h.connections
        .failing
        .lock()
        .expect("failing mutex poisoned")
        .insert("owner".to_string());
    let before = h.push.deliveries.lock().expect("deliveries mutex").len();
    let ctx = Arc::new(flare_im_server_runtime::Context::root().with_tenant_id("t1"));
    let error = h
        .service
        .deliver_to_conversation(&ctx, "g1", 1, b"must not send", &[])
        .await
        .unwrap_err();
    assert_eq!(error.code(), Some(ErrorCode::ServiceUnavailable));
    assert_eq!(
        h.push.deliveries.lock().expect("deliveries mutex").len(),
        before
    );
    let mut subscribed = h.subscriptions.local_subscribers("t1", "g1");
    subscribed.sort();
    assert_eq!(subscribed, ["c-bob", "c-owner"]);
}

#[tokio::test]
async fn batch_removed_members_cannot_receive_system_or_regular_messages_with_long_ttl() {
    let h = MemberHarness::new(
        UserConnections::with(&[("a", "c-a"), ("b", "c-b"), ("c", "c-c")]),
        std::time::Duration::from_secs(3600),
    );
    h.participants.set("g1", &["a", "b", "c"]);
    assert_eq!(
        h.deliver_group_message("g1", false).await,
        ["c-a", "c-b", "c-c"]
    );
    h.participants.set("g1", &["a"]);
    assert_eq!(h.deliver_group_message("g1", true).await, ["c-a"]);
    assert_eq!(h.deliver_group_message("g1", false).await, ["c-a"]);
    assert_eq!(h.participants.calls(), 3);
}

#[tokio::test]
async fn removal_authorization_does_not_require_a_visible_system_notification() {
    let h = MemberHarness::new(
        UserConnections::with(&[("a", "c-a"), ("b", "c-b"), ("c", "c-c")]),
        std::time::Duration::from_secs(3600),
    );
    h.participants.set("g1", &["a", "b", "c"]);
    h.deliver_group_message("g1", false).await;
    h.participants.set("g1", &["a"]);
    // No membership System is emitted when the product's message switch is off.
    assert_eq!(h.deliver_group_message("g1", false).await, ["c-a"]);
}

#[tokio::test]
async fn authoritative_empty_members_remove_every_previous_subscription_and_send_nothing() {
    let h = MemberHarness::new(
        UserConnections::with(&[("a", "c-a"), ("b", "c-b")]),
        std::time::Duration::from_secs(3600),
    );
    h.participants.set("g1", &["a", "b"]);
    h.deliver("g1").await;
    let before = h.push.deliveries.lock().expect("deliveries mutex").len();
    h.participants.set("g1", &[]);
    assert!(h.deliver("g1").await.is_empty());
    assert_eq!(
        h.push.deliveries.lock().expect("deliveries mutex").len(),
        before
    );
    assert!(h.subscriptions.local_subscribers("t1", "g1").is_empty());
}

#[tokio::test]
async fn unavailable_authority_never_falls_back_to_cached_members_or_subscribers() {
    let h = MemberHarness::new(
        UserConnections::with(&[("a", "c-a"), ("b", "c-b")]),
        std::time::Duration::from_secs(3600),
    );
    h.participants.set("g1", &["a", "b"]);
    h.deliver("g1").await;
    h.participants
        .failing
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let before = h.push.deliveries.lock().expect("deliveries mutex").len();
    let ctx = Arc::new(flare_im_server_runtime::Context::root().with_tenant_id("t1"));
    let error = h
        .service
        .deliver_to_conversation(&ctx, "g1", 1, b"no send", &[])
        .await
        .unwrap_err();
    assert_eq!(error.code(), Some(ErrorCode::ServiceUnavailable));
    assert_eq!(
        h.push.deliveries.lock().expect("deliveries mutex").len(),
        before
    );
    h.participants
        .failing
        .store(false, std::sync::atomic::Ordering::SeqCst);
    h.participants.set("g1", &["a"]);
    assert_eq!(h.deliver("g1").await, ["c-a"]);
}

#[tokio::test]
async fn a_late_eager_subscription_cannot_widen_the_current_delivery() {
    let h = MemberHarness::new(
        UserConnections::with(&[("a", "c-a"), ("b", "c-b")]),
        std::time::Duration::from_secs(3600),
    );
    h.participants.set("g1", &["a"]);
    *h.connections.late_join.lock().expect("late join mutex") = Some(LateSubscriptionJoin {
        subscriptions: h.subscriptions.clone(),
        tenant: "t1".into(),
        conversation: "g1".into(),
        connection: "c-b".into(),
    });
    assert_eq!(h.deliver("g1").await, ["c-a"]);
    assert!(
        h.subscriptions
            .local_subscribers("t1", "g1")
            .contains(&"c-b".into()),
        "the race fixture joined after the reconciliation baseline"
    );
    assert_eq!(h.deliver("g1").await, ["c-a"]);
    assert!(
        !h.subscriptions
            .local_subscribers("t1", "g1")
            .contains(&"c-b".into())
    );
}

#[tokio::test]
async fn batch_removal_revokes_every_device_without_removing_other_members_devices() {
    let h = MemberHarness::new(
        UserConnections::with(&[
            ("a", "a-mobile"),
            ("a", "a-web"),
            ("b", "b-mobile"),
            ("b", "b-web"),
            ("c", "c-web"),
        ]),
        std::time::Duration::from_secs(3600),
    );
    h.participants.set("g1", &["a", "b", "c"]);
    assert_eq!(
        h.deliver("g1").await,
        ["a-mobile", "a-web", "b-mobile", "b-web", "c-web"]
    );
    h.participants.set("g1", &["a"]);
    assert_eq!(h.deliver("g1").await, ["a-mobile", "a-web"]);
}

#[tokio::test]
async fn the_user_inbox_is_delivered_without_a_member_lookup() {
    let h = MemberHarness::new(UserConnections::default(), std::time::Duration::ZERO);
    let inbox = flare_im_core_contracts::constants::user_inbox::user_inbox_conversation_id("u1");
    h.subscriptions.join("t1", &inbox, "c-u1");

    assert_eq!(h.deliver(&inbox).await, ["c-u1"]);
    assert_eq!(h.participants.calls(), 0);
    assert_eq!(h.subscriptions.local_subscribers("t1", &inbox), ["c-u1"]);
}

// ── 送达确认跟踪 ──────────────────────────────────────────────────────────
// 消息 / 事件帧写出之前逐连接登记待确认的内容；帧本身不因连接而异，仍然一次扇出。

const PARKING: DeviceLinkState = DeviceLinkState {
    app_state: AppState::Parking,
    attention: Attention::Unspecified,
};
const DEFERRED: DeviceLinkState = DeviceLinkState {
    app_state: AppState::Deferred,
    attention: Attention::Unspecified,
};

fn alerting_message(conversation_id: &str, seq: u64) -> Message {
    Message {
        server_id: format!("m-{seq}"),
        conversation_id: conversation_id.to_string(),
        conversation_seq: seq,
        ..Default::default()
    }
}

fn t1() -> Ctx {
    Arc::new(flare_im_server_runtime::Context::root().with_tenant_id("t1"))
}

impl MemberHarness {
    /// 两个在线成员 a、b，各一条已登记送达确认跟踪的前台连接。
    fn with_two_watched_members() -> Self {
        let h = Self::new(
            UserConnections::with(&[("a", "c-a"), ("b", "c-b")]),
            std::time::Duration::from_secs(3600),
        );
        h.participants.set("g1", &["a", "b"]);
        for (user, connection) in [("a", "c-a"), ("b", "c-b")] {
            h.delivery
                .watch
                .register(connection, device(user), DeviceLinkState::FOREGROUND);
        }
        h
    }

    fn fanouts(&self) -> usize {
        self.push.deliveries.lock().expect("deliveries mutex").len()
    }
}

#[tokio::test]
async fn a_conversation_delivery_is_watched_on_every_connection_it_is_written_to() {
    let h = MemberHarness::with_two_watched_members();

    let result = h
        .service
        .push_message_to_conversation(&t1(), "g1", vec![alerting_message("g1", 7)])
        .await
        .expect("delivered");

    assert_eq!(result, (2, 0));
    assert_eq!(h.fanouts(), 1, "one frame, one fan-out");
    assert_eq!(h.push.last(), ["c-a", "c-b"]);
    for connection in ["c-a", "c-b"] {
        assert_eq!(
            h.delivery.watch.pending(connection),
            [DeliveryItem::new("g1", 7, "m-7")]
        );
    }
    assert!(h.delivery.handoffs.take().is_empty());
}

/// 托管中的连接不再收消息帧：可提示的内容交接给推送通道，其余连接照常投递；
/// 被摘出的连接不计成功也不计失败。
#[tokio::test]
async fn a_parked_connection_is_skipped_and_its_alert_handed_to_push() {
    let h = MemberHarness::with_two_watched_members();
    assert!(h.delivery.watch.set_device_state("c-b", PARKING));

    let result = h
        .service
        .push_message_to_conversation(&t1(), "g1", vec![alerting_message("g1", 7)])
        .await
        .expect("delivered");
    assert_eq!(result, (1, 0));
    assert_eq!(h.push.last(), ["c-a"]);
    let handoffs = h.delivery.handoffs.take();
    assert_eq!(handoffs.len(), 1);
    assert_eq!(handoffs[0].cause, DeviceHandoffCause::Parked);
    assert_eq!(handoffs[0].connection_id, "c-b");
    assert_eq!(handoffs[0].user_id, "b");
    assert_eq!(handoffs[0].pending.len(), 1);
    assert_eq!(handoffs[0].pending[0].conversation_id, "g1");
    assert_eq!(handoffs[0].pending[0].seq, 7);
    assert_eq!(handoffs[0].pending[0].message_id, "m-7");
    assert!(h.delivery.watch.pending("c-b").is_empty());

    // 全部托管：什么都不写，也不是失败。
    assert!(h.delivery.watch.set_device_state("c-a", PARKING));
    let fanouts = h.fanouts();
    let result = h
        .service
        .push_message_to_conversation(&t1(), "g1", vec![alerting_message("g1", 8)])
        .await
        .expect("nothing to write is not an error");
    assert_eq!(result, (0, 0));
    assert_eq!(h.fanouts(), fanouts);
    assert_eq!(h.delivery.handoffs.take().len(), 2);
}

/// 声明了 `Deferred` 的连接照常收到帧，但不登记待确认的内容，也不交接：推送路由已经直接
/// 给这台设备推送。同一帧里别的连接照常登记。
#[tokio::test]
async fn a_deferred_connection_gets_the_frame_without_being_watched() {
    let h = MemberHarness::with_two_watched_members();
    assert!(h.delivery.watch.set_device_state("c-b", DEFERRED));

    let result = h
        .service
        .push_message_to_conversation(&t1(), "g1", vec![alerting_message("g1", 7)])
        .await
        .expect("delivered");

    assert_eq!(result, (2, 0));
    assert_eq!(h.push.last(), ["c-a", "c-b"]);
    assert_eq!(
        h.delivery.watch.pending("c-a"),
        [DeliveryItem::new("g1", 7, "m-7")]
    );
    assert!(h.delivery.watch.pending("c-b").is_empty());
    assert!(h.delivery.handoffs.take().is_empty());
}

/// 事件批按其中可提示的事件登记；已读回执这类不提示的事件不登记；纯水位通知照常投递但
/// 不登记——客户端靠同步拉取那些消息，拉来的消息不回送达确认。
#[tokio::test]
async fn event_envelopes_are_watched_by_their_alerting_events_and_pure_pings_are_not() {
    let h = MemberHarness::with_two_watched_members();
    let message_event = Event {
        conversation_id: "g1".to_string(),
        conversation_seq: 7,
        r#type: EventType::EventMessage as i32,
        payload: Some(EventPayload::Message(alerting_message("g1", 7))),
        ..Default::default()
    };
    let read_receipt = Event {
        conversation_id: "g1".to_string(),
        conversation_seq: 8,
        r#type: EventType::EventReadReceipt as i32,
        ..Default::default()
    };

    h.service
        .deliver_event_envelope_to_conversation(
            &t1(),
            "g1",
            vec![message_event, read_receipt.clone()],
            "window-1",
            0,
            0,
            false,
        )
        .await
        .expect("delivered");
    assert_eq!(
        h.delivery.watch.pending("c-a"),
        [DeliveryItem::new("g1", 7, "m-7")]
    );

    // 只有不提示的事件：照常投递，不登记。
    h.service
        .deliver_event_envelope_to_conversation(
            &t1(),
            "g1",
            vec![read_receipt],
            "window-2",
            0,
            0,
            false,
        )
        .await
        .expect("delivered");
    assert_eq!(h.delivery.watch.pending("c-a").len(), 1);

    h.service
        .deliver_event_envelope_to_conversation(
            &t1(),
            "g1",
            Vec::new(),
            "window-3",
            9,
            EventDeliveryMode::Ping as i32,
            false,
        )
        .await
        .expect("delivered");
    assert_eq!(
        h.delivery.watch.pending("c-a"),
        [DeliveryItem::new("g1", 7, "m-7")]
    );
    assert_eq!(h.fanouts(), 3);
    assert!(h.delivery.handoffs.take().is_empty());
}

/// 按用户推送同样先登记再写；ACK 帧不是消息帧，不过送达确认跟踪，托管中的连接也照写。
#[tokio::test]
async fn per_user_pushes_are_watched_and_ack_frames_are_not_gated() {
    let connection =
        |id: &str| ConnectionInfo::new(id.into(), "u1".into(), "t1".into(), format!("dev-{id}"));
    let push = Arc::new(RecordingPushPort::default());
    let delivery = fixture(Default::default());
    let service = PushDomainService::new(
        push.clone(),
        Arc::new(TenantConnections(vec![connection("c1"), connection("c2")])),
        Arc::new(crate::application::handlers::ConversationSubscriptionRegistry::new()),
        Arc::new(
            crate::infrastructure::adapters::ConversationReadGrpcPool::new(
                crate::infrastructure::adapters::connection_context::test_support::test_signer(),
                Default::default(),
            ),
        ),
        Arc::new(flare_im_core_service_kit::metrics::AccessGatewayMetrics::new()),
        delivery.watch.clone(),
        test_encoder(),
    );
    delivery
        .watch
        .register("c1", device("u1"), DeviceLinkState::FOREGROUND);
    delivery.watch.register("c2", device("u1"), PARKING);
    let users = vec!["u1".to_string()];

    let rows = service
        .push_message_push_to_users(
            &t1(),
            &users,
            vec![alerting_message("g1", 7)],
            &ConnectionFilter::default(),
        )
        .await
        .expect("pushed");
    assert_eq!(rows, vec![("u1".to_string(), 1, 0, 0)]);
    assert_eq!(push.last(), ["c1"]);
    assert_eq!(
        delivery.watch.pending("c1"),
        [DeliveryItem::new("g1", 7, "m-7")]
    );
    let handoffs = delivery.handoffs.take();
    assert_eq!(handoffs.len(), 1);
    assert_eq!(handoffs[0].cause, DeviceHandoffCause::Parked);
    assert_eq!(handoffs[0].connection_id, "c2");

    service
        .push_ack_to_users(&t1(), &users, vec![1, 2, 3], &ConnectionFilter::default())
        .await
        .expect("ack pushed");
    assert_eq!(push.last(), ["c1", "c2"]);
    assert_eq!(delivery.watch.pending("c1").len(), 1);
    assert!(delivery.handoffs.take().is_empty());

    // 这个用户的设备全部托管：不写，提示已交接，不算离线待投。
    assert!(delivery.watch.set_device_state("c1", PARKING));
    let rows = service
        .push_message_push_to_users(
            &t1(),
            &users,
            vec![alerting_message("g1", 8)],
            &ConnectionFilter::default(),
        )
        .await
        .expect("pushed");
    assert_eq!(rows, vec![("u1".to_string(), 0, 0, 0)]);
    assert_eq!(delivery.handoffs.take().len(), 2);
}
