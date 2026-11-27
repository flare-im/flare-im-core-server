use super::*;
use async_trait::async_trait;
use flare_im_server_runtime::Context;
use flare_proto::PushTaskEnvelope;
use flare_proto::common::EventEnvelopeDeliveryMode;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

/// 测试里每个用户默认绑定的那台设备。
pub(super) fn phone(user_id: &str) -> String {
    format!("{user_id}-phone")
}

/// 「在线 / 离线」表换成设备可达视图：在线的人有会话，他默认的那台设备（见 `phone`）
/// 是活跃的；离线的人没有任何会话。
fn reachability_of(statuses: &HashMap<String, bool>) -> HashMap<String, UserReachability> {
    statuses
        .iter()
        .filter(|(_, online)| **online)
        .map(|(user_id, _)| {
            let mut reach = UserReachability::offline();
            reach.record_session(&phone(user_id), false);
            (user_id.clone(), reach)
        })
        .collect()
}

pub(super) struct MockOnlineStatusReader {
    pub(super) statuses: HashMap<String, bool>,
    pub(super) tenant_id: String,
}

#[async_trait]
impl OnlineStatusReader for MockOnlineStatusReader {
    async fn device_reachability(
        &self,
        _ctx: &flare_im_server_runtime::context::Ctx,
        user_ids: &[String],
    ) -> Result<HashMap<String, UserReachability>> {
        let mut reachability = reachability_of(&self.statuses);
        reachability.retain(|user_id, _| user_ids.contains(user_id));
        Ok(reachability)
    }

    fn default_tenant_id(&self) -> &str {
        &self.tenant_id
    }
}

/// 逐设备给出可达视图的在线来源，用于「电脑在线、手机已托管」这类按设备才分得清的用例。
/// `fail` 模拟在线状态查不到。
#[derive(Default)]
struct DeviceReachability {
    users: HashMap<String, UserReachability>,
    fail: bool,
    reads: AtomicUsize,
}

impl DeviceReachability {
    /// 每个用户：(用户, 活跃设备, 连接还在但提示归推送通道的设备)，设备之间用空格分隔。
    /// 第三栏是已托管或在后台不能自己提示的设备。
    fn of(users: &[(&str, &str, &str)]) -> Self {
        Self {
            users: users
                .iter()
                .map(|(user_id, live, push_owned)| {
                    let mut reach = UserReachability::offline();
                    for device_id in live.split_whitespace() {
                        reach.record_session(device_id, false);
                    }
                    for device_id in push_owned.split_whitespace() {
                        reach.record_session(device_id, true);
                    }
                    (user_id.to_string(), reach)
                })
                .collect(),
            ..Default::default()
        }
    }
}

#[async_trait]
impl OnlineStatusReader for DeviceReachability {
    async fn device_reachability(
        &self,
        _ctx: &flare_im_server_runtime::context::Ctx,
        user_ids: &[String],
    ) -> Result<HashMap<String, UserReachability>> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        if self.fail {
            return Err(flare_im_server_runtime::error::FlareError::localized(
                ErrorCode::ServiceUnavailable,
                "online unavailable",
            ));
        }
        Ok(self
            .users
            .iter()
            .filter(|(user_id, _)| user_ids.contains(user_id))
            .map(|(user_id, reach)| (user_id.clone(), reach.clone()))
            .collect())
    }

    fn default_tenant_id(&self) -> &str {
        "tenant-a"
    }
}

/// 可控的设备绑定。`devices` 为 `None` 时每个用户都绑定了一台设备（见 `phone`）；
/// `fail` 模拟绑定所在的 Redis 不可用。
#[derive(Default)]
pub(super) struct MockDeviceBindings {
    pub(super) devices: Option<HashMap<String, Vec<String>>>,
    pub(super) fail: bool,
    pub(super) batch_reads: AtomicUsize,
    pub(super) fresh_reads: AtomicUsize,
}

impl MockDeviceBindings {
    /// 只有列出的用户有绑定，各自绑定列出的设备（用空格分隔）。
    pub(super) fn of(devices: &[(&str, &str)]) -> Self {
        Self {
            devices: Some(
                devices
                    .iter()
                    .map(|(user_id, devices)| {
                        (
                            user_id.to_string(),
                            devices.split_whitespace().map(str::to_string).collect(),
                        )
                    })
                    .collect(),
            ),
            ..Default::default()
        }
    }

    fn bound(&self, user_id: &str) -> BoundDevices {
        match &self.devices {
            Some(devices) => devices.get(user_id).cloned().unwrap_or_default().into(),
            None => vec![phone(user_id)].into(),
        }
    }

    fn unavailable() -> flare_im_server_runtime::error::FlareError {
        flare_im_server_runtime::error::FlareError::localized(
            ErrorCode::ServiceUnavailable,
            "device binding registry unavailable",
        )
    }
}

#[async_trait]
impl DeviceBindingRepository for MockDeviceBindings {
    async fn bound_devices(
        &self,
        _ctx: &flare_im_server_runtime::context::Ctx,
        _tenant_id: &str,
        user_ids: &[String],
    ) -> Result<HashMap<String, BoundDevices>> {
        self.batch_reads.fetch_add(1, Ordering::SeqCst);
        if self.fail {
            return Err(Self::unavailable());
        }
        Ok(user_ids
            .iter()
            .map(|user_id| (user_id.clone(), self.bound(user_id)))
            .filter(|(_, devices)| !devices.is_empty())
            .collect())
    }

    async fn bound_devices_fresh(
        &self,
        _ctx: &flare_im_server_runtime::context::Ctx,
        _tenant_id: &str,
        user_id: &str,
    ) -> Result<BoundDevices> {
        self.fresh_reads.fetch_add(1, Ordering::SeqCst);
        if self.fail {
            return Err(Self::unavailable());
        }
        Ok(self.bound(user_id))
    }
}

/// 每个用户都绑定了一台设备的路由器，其余依赖由用例给出。
fn test_router(
    online_status: Arc<dyn OnlineStatusReader>,
    conversation_online_index: Arc<dyn ConversationOnlineIndexReader>,
    publisher: Arc<dyn PushTaskPublisher>,
) -> PushRouterHandler {
    PushRouterHandler::new(
        online_status,
        conversation_online_index,
        Arc::new(MockDeviceBindings::default()),
        publisher,
    )
}

#[test]
fn missing_or_noncanonical_tenant_cannot_be_replaced_by_deployment_default() {
    let handler = test_router(
        Arc::new(MockOnlineStatusReader {
            statuses: HashMap::new(),
            tenant_id: "0".into(),
        }),
        Arc::new(MockConversationOnlineIndexReader {
            user_ids: Vec::new(),
            calls: Arc::new(AtomicUsize::new(0)),
        }),
        Arc::new(MockPushTaskPublisher::default()),
    );
    for tenant in [None, Some("default"), Some(" t1"), Some("t1:other")] {
        let mut ctx = Context::root();
        if let Some(tenant) = tenant {
            ctx = ctx.with_tenant_id(tenant);
        }
        let ctx = Arc::new(ctx);
        assert_eq!(
            handler.request_tenant_id(&ctx).unwrap_err().code(),
            Some(ErrorCode::PermissionDenied)
        );
    }
    let scoped = Arc::new(Context::root().with_tenant_id("t1"));
    assert_eq!(handler.request_tenant_id(&scoped).unwrap(), "t1");
}

#[tokio::test]
async fn push_envelope_tenant_must_equal_routing_context() {
    let handler = test_router(
        Arc::new(MockOnlineStatusReader {
            statuses: HashMap::new(),
            tenant_id: "0".into(),
        }),
        Arc::new(MockConversationOnlineIndexReader {
            user_ids: Vec::new(),
            calls: Arc::new(AtomicUsize::new(0)),
        }),
        Arc::new(MockPushTaskPublisher::default()),
    );
    let ctx = Arc::new(Context::root().with_tenant_id("t1"));
    let envelope = PushEnvelope {
        tenant_id: "t2".into(),
        ..Default::default()
    };
    assert_eq!(
        handler
            .handle_push_envelope(&ctx, envelope)
            .await
            .unwrap_err()
            .code(),
        Some(ErrorCode::PermissionDenied)
    );
}

/// A plugin realtime packet becomes one online Capability task for every recipient, without
/// an online index read, keeping the packet and its expiry; no offline task is ever made.
#[tokio::test]
async fn capability_envelopes_make_online_tasks_only() {
    let publisher = Arc::new(MockPushTaskPublisher::default());
    let handler = test_router(
        Arc::new(MockOnlineStatusReader {
            statuses: HashMap::from([("u1".to_string(), true), ("u2".to_string(), false)]),
            tenant_id: "0".into(),
        }),
        Arc::new(MockConversationOnlineIndexReader {
            user_ids: Vec::new(),
            calls: Arc::new(AtomicUsize::new(0)),
        }),
        publisher.clone(),
    );
    let packet = flare_proto::common::CapabilityPacket {
        capability_id: "plugin.call".into(),
        packet_type: "call.snapshot".into(),
        version: "1".into(),
        payload: b"{}".to_vec(),
        correlation_id: Some("d-1".into()),
        ..Default::default()
    };
    let envelope = PushEnvelope {
        envelope_id: "env-1".into(),
        tenant_id: "t1".into(),
        target_type: flare_proto::PushTargetType::Users as i32,
        target_user_ids: vec!["u1".into(), "u2".into()],
        payload_kind: flare_proto::PushPayloadKind::Capability as i32,
        options: Some(flare_proto::common::PushOptions {
            priority: 9,
            expire_at: Some(1_730_000_060_000),
            ..Default::default()
        }),
        payload: Some(push_envelope::Payload::Capability(packet.clone())),
        ..Default::default()
    };
    let ctx = Arc::new(Context::root().with_tenant_id("t1"));
    handler.handle_push_envelope(&ctx, envelope).await.unwrap();

    assert!(publisher.offline.lock().unwrap().is_empty());
    let online = publisher.online.lock().unwrap();
    assert_eq!(online.len(), 1);
    let task = &online[0].1;
    assert_eq!(task.tenant_id, "t1");
    assert_eq!(task.message_id, "d-1");
    assert_eq!(task.payload_kind, PushTaskPayloadKind::Capability as i32);
    let request =
        access_gateway::PushCapabilityRequest::decode(task.push_payload.as_slice()).unwrap();
    assert_eq!(request.user_ids, vec!["u1", "u2"]);
    assert_eq!(request.packet, Some(packet));
    assert_eq!(
        request.options.map(|o| o.expire_at_ms),
        Some(1_730_000_060_000)
    );
}

#[derive(Default)]
pub(super) struct MockPushTaskPublisher {
    pub(super) online: Mutex<Vec<(Option<String>, PushTaskEnvelope)>>,
    pub(super) offline: Mutex<Vec<(Option<String>, PushTaskEnvelope)>>,
    /// 每条离线任务走的优先级通道，与 `offline` 一一对应。
    pub(super) offline_lanes: Mutex<Vec<OfflineLane>>,
    /// 模拟 broker 不可用：离线任务发布失败。
    pub(super) fail_offline: bool,
}

impl MockPushTaskPublisher {
    /// 发出的离线任务，连同它们的通道。
    pub(super) fn offline_with_lanes(&self) -> Vec<(PushTaskEnvelope, OfflineLane)> {
        let offline = self.offline.lock().expect("offline task lock poisoned");
        let lanes = self
            .offline_lanes
            .lock()
            .expect("offline lane lock poisoned");
        offline
            .iter()
            .map(|(_, task)| task.clone())
            .zip(lanes.iter().copied())
            .collect()
    }
}

#[async_trait]
impl PushTaskPublisher for MockPushTaskPublisher {
    async fn publish_online_task(
        &self,
        _ctx: &flare_im_server_runtime::context::Ctx,
        key: Option<&str>,
        payload: Vec<u8>,
    ) -> Result<()> {
        let task =
            PushTaskEnvelope::decode(payload.as_slice()).expect("online task payload must decode");
        self.online
            .lock()
            .expect("online task lock poisoned")
            .push((key.map(ToString::to_string), task));
        Ok(())
    }

    async fn publish_offline_task(
        &self,
        _ctx: &flare_im_server_runtime::context::Ctx,
        lane: OfflineLane,
        key: Option<&str>,
        payload: Vec<u8>,
    ) -> Result<()> {
        if self.fail_offline {
            return Err(flare_im_server_runtime::error::FlareError::system(
                "mq publish failed",
            ));
        }
        let task =
            PushTaskEnvelope::decode(payload.as_slice()).expect("offline task payload must decode");
        // 两把锁按同一顺序拿，任务与通道一一对应。
        let mut offline = self.offline.lock().expect("offline task lock poisoned");
        let mut lanes = self
            .offline_lanes
            .lock()
            .expect("offline lane lock poisoned");
        offline.push((key.map(ToString::to_string), task));
        lanes.push(lane);
        Ok(())
    }
}

pub(super) struct MockConversationOnlineIndexReader {
    pub(super) user_ids: Vec<String>,
    pub(super) calls: Arc<AtomicUsize>,
}

#[async_trait]
impl ConversationOnlineIndexReader for MockConversationOnlineIndexReader {
    async fn online_user_ids(
        &self,
        _ctx: &flare_im_server_runtime::context::Ctx,
        conversation_id: &str,
    ) -> Result<Vec<String>> {
        assert_eq!(conversation_id, "conversation-large");
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(self.user_ids.clone())
    }
}

/// 可控的免打扰来源：`muted` 是静音名单，`fail` 用来模拟查询不可用。
#[derive(Default)]
struct MockNotifyPolicy {
    muted: Vec<String>,
    mention_only: Vec<String>,
    /// 群路径用：`None` 模拟「超过成员上限」。
    participants: Option<HashMap<String, NotifyPreference>>,
    /// 超过成员上限时开启了「全部消息通知」的订阅者。
    subscribers: Vec<String>,
    fail: bool,
    calls: Arc<AtomicUsize>,
}

#[async_trait]
impl NotifyPolicyRepository for MockNotifyPolicy {
    async fn preferences_for(
        &self,
        _ctx: &flare_im_server_runtime::context::Ctx,
        _conversation_id: &str,
        user_ids: &[String],
    ) -> std::result::Result<
        HashMap<String, NotifyPreference>,
        flare_im_server_runtime::error::FlareError,
    > {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if self.fail {
            return Err(flare_im_server_runtime::error::FlareError::localized(
                ErrorCode::ServiceUnavailable,
                "boom",
            ));
        }
        Ok(user_ids
            .iter()
            .map(|user_id| {
                (
                    user_id.clone(),
                    NotifyPreference {
                        muted: self.muted.contains(user_id),
                        mention_only: self.mention_only.contains(user_id),
                    },
                )
            })
            .collect())
    }

    async fn all_participants(
        &self,
        _ctx: &flare_im_server_runtime::context::Ctx,
        _conversation_id: &str,
        _cap: usize,
    ) -> std::result::Result<
        Option<HashMap<String, NotifyPreference>>,
        flare_im_server_runtime::error::FlareError,
    > {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(self.participants.clone())
    }

    async fn notification_subscribers(
        &self,
        _ctx: &flare_im_server_runtime::context::Ctx,
        _conversation_id: &str,
    ) -> std::result::Result<Vec<String>, flare_im_server_runtime::error::FlareError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(self.subscribers.clone())
    }

    async fn participant_page(
        &self,
        _ctx: &flare_im_server_runtime::context::Ctx,
        _conversation_id: &str,
        _cursor: &str,
        _limit: usize,
    ) -> std::result::Result<
        crate::domain::repository::ParticipantPage,
        flare_im_server_runtime::error::FlareError,
    > {
        Ok(crate::domain::repository::ParticipantPage::default())
    }
}

/// 造一个「一在线一离线」的场景，返回 (离线任务的用户列表, 在线任务条数, 策略查询次数)。
async fn run_targeted_push(muted: Vec<String>, fail: bool) -> (Vec<String>, usize, usize) {
    let online = Arc::new(MockOnlineStatusReader {
        statuses: HashMap::from([
            ("user-online".to_string(), true),
            ("user-offline".to_string(), false),
        ]),
        tenant_id: "tenant-a".to_string(),
    });
    let index = Arc::new(MockConversationOnlineIndexReader {
        user_ids: vec![],
        calls: Arc::new(AtomicUsize::new(0)),
    });
    let publisher = Arc::new(MockPushTaskPublisher::default());
    let calls = Arc::new(AtomicUsize::new(0));
    let handler = test_router(online.clone(), index, publisher.clone()).with_notify_policy(
        Arc::new(MockNotifyPolicy {
            participants: None,
            mention_only: Vec::new(),
            muted,
            subscribers: Vec::new(),
            fail,
            calls: calls.clone(),
        }),
    );

    let ctx = Arc::new(Context::root().with_tenant_id("tenant-a"));
    let user_ids = vec!["user-online".to_string(), "user-offline".to_string()];
    let statuses = HashMap::from([
        ("user-online".to_string(), true),
        ("user-offline".to_string(), false),
    ]);
    let headers = HashMap::new();
    handler
        .publish_targeted_tasks(
            &ctx,
            &user_ids,
            &reachability_of(&statuses),
            PushTaskTemplate {
                message_id: "m-1",
                conversation_id: "conversation-1",
                tenant_id: "tenant-a",
                priority: 5,
                expire_at: None,
                push_payload: &mobile_message_payload_fixture(),
                headers: &headers,
                payload_kind: PushTaskPayloadKind::Message as i32,
            },
            false,
        )
        .await
        .expect("publish");

    let offline_users: Vec<String> = publisher
        .offline
        .lock()
        .expect("offline lock")
        .iter()
        .map(|(_, task)| task.user_id.clone())
        .collect();
    let online_count = publisher.online.lock().expect("online lock").len();
    (offline_users, online_count, calls.load(Ordering::SeqCst))
}

/// 跑一次「群广播」，返回 (离线任务用户, 在线任务条数)。`members` 为 `None` 模拟超过成员上限，
/// 这时只枚举 `subscribers`。
async fn run_conversation_broadcast(
    members: Option<HashMap<String, NotifyPreference>>,
    subscribers: Vec<String>,
) -> (Vec<String>, usize) {
    let publisher = Arc::new(MockPushTaskPublisher::default());
    let handler = test_router(
        Arc::new(MockOnlineStatusReader {
            // group-online 在线，group-offline 离线
            statuses: HashMap::from([("group-online".to_string(), true)]),
            tenant_id: "tenant-a".to_string(),
        }),
        Arc::new(MockConversationOnlineIndexReader {
            user_ids: Vec::new(),
            calls: Arc::new(AtomicUsize::new(0)),
        }),
        publisher.clone(),
    )
    .with_notify_policy(Arc::new(MockNotifyPolicy {
        muted: Vec::new(),
        mention_only: Vec::new(),
        participants: members,
        subscribers,
        fail: false,
        calls: Arc::new(AtomicUsize::new(0)),
    }));

    // 大群：读扩散下收件人为空，只带会话 id。
    let req = access_gateway::PushEventRequest {
        user_ids: Vec::new(),
        events: vec![flare_proto::common::Event {
            conversation_id: "conversation-large".to_string(),
            conversation_seq: 3,
            r#type: EventType::EventMessage as i32,
            payload: Some(flare_proto::common::event::Payload::Message(
                flare_proto::common::Message {
                    conversation_id: "conversation-large".to_string(),
                    server_id: "m-3".to_string(),
                    ..Default::default()
                },
            )),
            ..Default::default()
        }],
        conversation_id: "conversation-large".to_string(),
        max_conversation_seq: 3,
        delivery_mode: flare_proto::common::EventEnvelopeDeliveryMode::PingWithInline as i32,
        inline_events_truncated: false,
        options: None,
    };

    let ctx = Arc::new(Context::root().with_tenant_id("tenant-a"));
    handler.handle_event(&ctx, req).await.expect("handle_event");
    let offline = publisher
        .offline
        .lock()
        .expect("offline lock")
        .iter()
        .map(|(_, task)| task.user_id.clone())
        .collect();
    let online = publisher.online.lock().expect("online lock").len();
    (offline, online)
}

/// 大群此前只发在线广播，离线成员一条推送都收不到。
#[tokio::test]
async fn all_push_routes_preserve_request_tenant_instead_of_deployment_default() {
    for route in ["message", "targeted_event", "online_index", "broadcast"] {
        let publisher = Arc::new(MockPushTaskPublisher::default());
        let handler = test_router(
            Arc::new(MockOnlineStatusReader {
                statuses: HashMap::new(),
                tenant_id: "0".to_string(),
            }),
            Arc::new(MockConversationOnlineIndexReader {
                user_ids: vec!["same-user".to_string()],
                calls: Arc::new(AtomicUsize::new(0)),
            }),
            publisher.clone(),
        )
        .with_notify_policy(Arc::new(MockNotifyPolicy {
            muted: vec![],
            mention_only: vec![],
            participants: Some(HashMap::from([(
                "same-user".to_string(),
                NotifyPreference::default(),
            )])),
            subscribers: Vec::new(),
            fail: false,
            calls: Arc::new(AtomicUsize::new(0)),
        }));
        for tenant in ["tenant-a", "tenant-b"] {
            let ctx = Arc::new(Context::root().with_tenant_id(tenant));
            let request = access_gateway::PushEventRequest {
                conversation_id: "conversation-large".to_string(),
                events: vec![flare_proto::common::Event {
                    conversation_id: "conversation-large".to_string(),
                    r#type: EventType::EventMessage as i32,
                    payload: Some(flare_proto::common::event::Payload::Message(
                        flare_proto::common::Message::default(),
                    )),
                    ..Default::default()
                }],
                ..Default::default()
            };
            match route {
                "message" => handler
                    .handle_message(
                        &ctx,
                        access_gateway::PushMessageRequest {
                            user_ids: vec!["same-user".to_string()],
                            messages: vec![flare_proto::common::Message::default()],
                            ..Default::default()
                        },
                    )
                    .await
                    .unwrap(),
                "targeted_event" => handler
                    .publish_event_to_user_batch(&ctx, &request, &["same-user".to_string()], false)
                    .await
                    .unwrap(),
                "online_index" => handler
                    .publish_event_to_online_index_batch(&ctx, &request, &["same-user".to_string()])
                    .await
                    .unwrap(),
                "broadcast" => handler.handle_event(&ctx, request).await.unwrap(),
                _ => unreachable!(),
            }
            let online = std::mem::take(&mut *publisher.online.lock().unwrap());
            let offline = std::mem::take(&mut *publisher.offline.lock().unwrap());
            assert!(!online.is_empty() || !offline.is_empty(), "{route}");
            if route == "broadcast" {
                assert_eq!(online.len(), 1);
                assert_eq!(offline.len(), 1, "offline fanout retains tenant too");
            }
            for (_, task) in online.into_iter().chain(offline) {
                assert_eq!(task.tenant_id, tenant, "{route}");
            }
        }
    }
}

/// 大群此前只发在线广播，离线成员一条推送都收不到。
#[tokio::test]
async fn large_conversation_broadcast_also_pushes_offline_members() {
    let (offline, online) = run_conversation_broadcast(
        Some(HashMap::from([
            ("group-online".to_string(), NotifyPreference::default()),
            ("group-offline".to_string(), NotifyPreference::default()),
        ])),
        Vec::new(),
    )
    .await;
    assert_eq!(
        offline,
        vec!["group-offline".to_string()],
        "离线成员必须补一条离线推送任务，实际 {offline:?}"
    );
    // 在线仍走会话广播（一条），不给在线成员再发一份，否则会重复。
    assert_eq!(online, 1, "在线侧只应有那条会话广播任务");
}

/// 超过成员上限的群只推开启了「全部消息通知」的订阅者，不是整体跳过，也不是随机推一部分人。
#[tokio::test]
async fn an_oversized_conversation_pushes_its_subscribers() {
    let (offline, online) = run_conversation_broadcast(
        None,
        vec!["group-offline".to_string(), "group-online".to_string()],
    )
    .await;
    assert_eq!(
        offline,
        vec!["group-offline".to_string()],
        "订阅者里离线的那位收到推送，在线的不推，实际 {offline:?}"
    );
    assert_eq!(online, 1, "在线广播照常");

    let (offline, _) = run_conversation_broadcast(None, Vec::new()).await;
    assert!(
        offline.is_empty(),
        "没有订阅者就没有人要推，实际 {offline:?}"
    );
}

/// 「只接收@我」：没点名的消息不产生离线推送，点名的照常推。
///
/// 注意这只影响**离线推送**——消息本身照常投递，时间线不会缺内容。
async fn run_mention_only_push(
    text: &str,
    mentions: Vec<flare_proto::common::Mention>,
) -> Vec<String> {
    use flare_proto::common::{Message, MessageContent, TextContent, message_content::Content};

    let publisher = Arc::new(MockPushTaskPublisher::default());
    let handler = test_router(
        Arc::new(MockOnlineStatusReader {
            statuses: HashMap::from([("user-offline".to_string(), false)]),
            tenant_id: "tenant-a".to_string(),
        }),
        Arc::new(MockConversationOnlineIndexReader {
            user_ids: Vec::new(),
            calls: Arc::new(AtomicUsize::new(0)),
        }),
        publisher.clone(),
    )
    .with_notify_policy(Arc::new(MockNotifyPolicy {
        muted: Vec::new(),
        mention_only: vec!["user-offline".to_string()],
        participants: None,
        subscribers: Vec::new(),
        fail: false,
        calls: Arc::new(AtomicUsize::new(0)),
    }));

    let req = access_gateway::PushEventRequest {
        user_ids: vec!["user-offline".to_string()],
        events: vec![flare_proto::common::Event {
            conversation_id: "conversation-group".to_string(),
            conversation_seq: 9,
            r#type: EventType::EventMessage as i32,
            payload: Some(flare_proto::common::event::Payload::Message(Message {
                conversation_id: "conversation-group".to_string(),
                server_id: "m-9".to_string(),
                content: Some(MessageContent {
                    content: Some(Content::Text(TextContent {
                        text: text.to_string(),
                        mentions,
                    })),
                }),
                ..Default::default()
            })),
            ..Default::default()
        }],
        conversation_id: "conversation-group".to_string(),
        max_conversation_seq: 9,
        delivery_mode: flare_proto::common::EventEnvelopeDeliveryMode::PingWithInline as i32,
        inline_events_truncated: false,
        options: None,
    };

    let ctx = Arc::new(Context::root().with_tenant_id("tenant-a"));
    handler.handle_event(&ctx, req).await.expect("handle_event");
    publisher
        .offline
        .lock()
        .expect("offline lock")
        .iter()
        .map(|(_, task)| task.user_id.clone())
        .collect()
}

/// 偏好查询**每条消息只做一次**。
///
/// 免打扰与「只接收@我」读的是同一批参与者行；曾经分两个方法各查一次，
/// 等于把大群的翻页 RPC 直接翻倍。这条用例钉住合并后的调用次数。
#[tokio::test]
async fn notify_preferences_are_fetched_once_per_push() {
    let calls = Arc::new(AtomicUsize::new(0));
    let publisher = Arc::new(MockPushTaskPublisher::default());
    let handler = test_router(
        Arc::new(MockOnlineStatusReader {
            statuses: HashMap::from([("user-offline".to_string(), false)]),
            tenant_id: "tenant-a".to_string(),
        }),
        Arc::new(MockConversationOnlineIndexReader {
            user_ids: Vec::new(),
            calls: Arc::new(AtomicUsize::new(0)),
        }),
        publisher.clone(),
    )
    .with_notify_policy(Arc::new(MockNotifyPolicy {
        muted: Vec::new(),
        mention_only: Vec::new(),
        participants: None,
        subscribers: Vec::new(),
        fail: false,
        calls: calls.clone(),
    }));

    let ctx = Arc::new(Context::root().with_tenant_id("tenant-a"));
    let headers = HashMap::new();
    handler
        .publish_targeted_tasks(
            &ctx,
            &["user-offline".to_string()],
            &HashMap::new(),
            PushTaskTemplate {
                message_id: "m-1",
                conversation_id: "conversation-1",
                tenant_id: "tenant-a",
                priority: 5,
                expire_at: None,
                push_payload: &mobile_message_payload_fixture(),
                headers: &headers,
                payload_kind: PushTaskPayloadKind::Message as i32,
            },
            false,
        )
        .await
        .expect("publish");

    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "一次推送只该查一次通知偏好，实际 {} 次",
        calls.load(Ordering::SeqCst)
    );
}

#[tokio::test]
async fn mention_only_skips_offline_push_when_not_mentioned() {
    let offline = run_mention_only_push("大家早", Vec::new()).await;
    assert!(
        offline.is_empty(),
        "设了「只接收@我」的人，没点名的消息不该产生离线推送，实际 {offline:?}"
    );
}

#[tokio::test]
async fn mention_only_still_pushes_when_mentioned() {
    let offline = run_mention_only_push(
        "@某人 看一下",
        vec![flare_proto::common::Mention {
            r#type: flare_proto::common::MentionType::User as i32,
            user_id: "user-offline".to_string(),
            ..Default::default()
        }],
    )
    .await;
    assert_eq!(
        offline,
        vec!["user-offline".to_string()],
        "点名了就必须推——这条用例防的是把「只接收@我」做成「什么都不接收」"
    );
}

#[tokio::test]
async fn mention_all_counts_as_mentioning_everyone() {
    let offline = run_mention_only_push(
        "@所有人 通知",
        vec![flare_proto::common::Mention {
            r#type: flare_proto::common::MentionType::All as i32,
            ..Default::default()
        }],
    )
    .await;
    assert_eq!(offline, vec!["user-offline".to_string()]);
}

/// 群消息走「带收件人的内联事件」这条路。这里曾把所有收件人一律当成在线，
/// 于是一个离线任务都建不出来——离线群成员收不到任何推送通知。
/// 这条用例钉住：离线收件人必须产生离线任务。
#[tokio::test]
async fn inline_event_creates_offline_tasks_for_offline_recipients() {
    let publisher = Arc::new(MockPushTaskPublisher::default());
    let handler = test_router(
        Arc::new(MockOnlineStatusReader {
            statuses: HashMap::from([
                ("user-online".to_string(), true),
                ("user-offline".to_string(), false),
            ]),
            tenant_id: "tenant-a".to_string(),
        }),
        Arc::new(MockConversationOnlineIndexReader {
            user_ids: Vec::new(),
            calls: Arc::new(AtomicUsize::new(0)),
        }),
        publisher.clone(),
    );

    let ctx = Arc::new(Context::root().with_tenant_id("tenant-a"));
    let req = access_gateway::PushEventRequest {
        user_ids: vec!["user-online".to_string(), "user-offline".to_string()],
        events: vec![flare_proto::common::Event {
            conversation_id: "conversation-group".to_string(),
            conversation_seq: 7,
            r#type: EventType::EventMessage as i32,
            payload: Some(flare_proto::common::event::Payload::Message(
                flare_proto::common::Message {
                    conversation_id: "conversation-group".to_string(),
                    server_id: "m-7".to_string(),
                    ..Default::default()
                },
            )),
            ..Default::default()
        }],
        conversation_id: "conversation-group".to_string(),
        max_conversation_seq: 7,
        delivery_mode: flare_proto::common::EventEnvelopeDeliveryMode::PingWithInline as i32,
        inline_events_truncated: false,
        options: None,
    };

    handler.handle_event(&ctx, req).await.expect("handle_event");

    let offline_users: Vec<String> = publisher
        .offline
        .lock()
        .expect("offline lock")
        .iter()
        .map(|(_, task)| task.user_id.clone())
        .collect();
    assert_eq!(
        offline_users,
        vec!["user-offline".to_string()],
        "离线收件人必须产生离线推送任务，实际 {offline_users:?}"
    );
    assert_eq!(
        publisher.online.lock().expect("online lock").len(),
        1,
        "在线收件人仍走在线任务，不受影响"
    );
}

#[tokio::test]
async fn muted_conversation_gets_no_offline_push() {
    let (offline_users, online_count, _) =
        run_targeted_push(vec!["user-offline".to_string()], false).await;
    assert!(
        offline_users.is_empty(),
        "设了免打扰的离线用户不该产生离线推送任务，实际 {offline_users:?}"
    );
    // 在线那一路完全不受影响：他们的事件走长连接，提不提示由客户端决定。
    assert_eq!(online_count, 1);
}

#[tokio::test]
async fn sync_only_notice_ignores_mobile_mute_and_stale_online_index_without_offline_fanout() {
    use flare_proto::common::{
        Event, Message, MessageContent, NotificationContent, event::Payload,
        message_content::Content,
    };
    let publisher = Arc::new(MockPushTaskPublisher::default());
    let calls = Arc::new(AtomicUsize::new(0));
    let handler = test_router(
        Arc::new(MockOnlineStatusReader {
            statuses: HashMap::from([("recipient".into(), false)]),
            tenant_id: "tenant-a".into(),
        }),
        Arc::new(MockConversationOnlineIndexReader {
            user_ids: vec![],
            calls: Arc::new(AtomicUsize::new(0)),
        }),
        publisher.clone(),
    )
    .with_notify_policy(Arc::new(MockNotifyPolicy {
        muted: vec!["recipient".into()],
        mention_only: vec![],
        participants: None,
        subscribers: Vec::new(),
        fail: false,
        calls: calls.clone(),
    }));
    let req = access_gateway::PushEventRequest {
        user_ids: vec!["recipient".into()],
        events: vec![Event {
            r#type: EventType::EventMessage as i32,
            payload: Some(Payload::Message(Message {
                content: Some(MessageContent {
                    content: Some(Content::Notification(NotificationContent::default())),
                }),
                ..Default::default()
            })),
            ..Default::default()
        }],
        ..Default::default()
    };
    handler
        .handle_event(&Arc::new(Context::root().with_tenant_id("tenant-a")), req)
        .await
        .unwrap();
    assert_eq!(
        publisher.online.lock().unwrap().len(),
        1,
        "required client event still attempts the actual connection"
    );
    assert!(publisher.offline.lock().unwrap().is_empty());
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "no optional-notification directory lookup"
    );
}

#[tokio::test]
async fn unmuted_user_still_gets_offline_push() {
    let (offline_users, _, _) = run_targeted_push(vec![], false).await;
    assert_eq!(offline_users, vec!["user-offline".to_string()]);
}

#[tokio::test]
async fn mute_lookup_failure_still_sends_push() {
    // fail-open：免打扰是偏好不是安全边界，「该静音的响一声」远好过「该到的没到」。
    let (offline_users, _, _) = run_targeted_push(vec!["user-offline".to_string()], true).await;
    assert_eq!(offline_users, vec!["user-offline".to_string()]);
}

#[tokio::test]
async fn online_only_push_never_queries_mute_settings() {
    // online_only 压根不会产生离线任务，不该为此多打一次查询。
    let online = Arc::new(MockOnlineStatusReader {
        statuses: HashMap::from([("user-offline".to_string(), false)]),
        tenant_id: "tenant-a".to_string(),
    });
    let index = Arc::new(MockConversationOnlineIndexReader {
        user_ids: vec![],
        calls: Arc::new(AtomicUsize::new(0)),
    });
    let publisher = Arc::new(MockPushTaskPublisher::default());
    let calls = Arc::new(AtomicUsize::new(0));
    let handler =
        test_router(online, index, publisher).with_notify_policy(Arc::new(MockNotifyPolicy {
            participants: None,
            mention_only: Vec::new(),
            muted: vec!["user-offline".to_string()],
            subscribers: Vec::new(),
            fail: false,
            calls: calls.clone(),
        }));
    let headers = HashMap::new();
    handler
        .publish_targeted_tasks(
            &Arc::new(Context::root()),
            &["user-offline".to_string()],
            &HashMap::new(),
            PushTaskTemplate {
                message_id: "m-1",
                conversation_id: "conversation-1",
                tenant_id: "tenant-a",
                priority: 5,
                expire_at: None,
                push_payload: &mobile_message_payload_fixture(),
                headers: &headers,
                payload_kind: PushTaskPayloadKind::Message as i32,
            },
            true,
        )
        .await
        .expect("publish");
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn recipientless_conversation_ping_uses_online_index() {
    let online = Arc::new(MockOnlineStatusReader {
        statuses: HashMap::new(),
        tenant_id: "tenant-a".to_string(),
    });
    let publisher = Arc::new(MockPushTaskPublisher::default());
    let online_index = Arc::new(MockConversationOnlineIndexReader {
        user_ids: vec!["online-a".to_string(), "online-c".to_string()],
        calls: Arc::new(AtomicUsize::new(0)),
    });
    let handler = test_router(online, online_index.clone(), publisher.clone());
    let ctx: flare_im_server_runtime::context::Ctx = Arc::new(
        Context::with_request_id("req-recipientless-ping")
            .with_trace_id("trace-recipientless-ping")
            .with_tenant_id("tenant-a"),
    );

    handler
        .handle_event(
            &ctx,
            access_gateway::PushEventRequest {
                user_ids: vec![],
                events: vec![],
                options: None,
                conversation_id: "conversation-large".to_string(),
                max_conversation_seq: 42,
                delivery_mode: EventEnvelopeDeliveryMode::Ping as i32,
                inline_events_truncated: true,
            },
        )
        .await
        .expect("recipient-less ping should route");
    assert_eq!(online_index.calls.load(Ordering::SeqCst), 1);

    let online_tasks = publisher
        .online
        .lock()
        .expect("online task lock poisoned")
        .clone();
    let offline_tasks = publisher
        .offline
        .lock()
        .expect("offline task lock poisoned")
        .clone();
    assert_eq!(offline_tasks.len(), 0, "pure ping must skip offline tasks");
    assert_eq!(
        online_tasks
            .iter()
            .map(|(key, _)| key.as_deref())
            .collect::<Vec<_>>(),
        vec![Some("conversation-large")]
    );

    for (_key, task) in online_tasks {
        assert_eq!(task.conversation_id, "conversation-large");
        assert_eq!(task.tenant_id, "tenant-a");
        let push = access_gateway::PushEventRequest::decode(task.push_payload.as_slice())
            .expect("push event request should decode");
        assert!(push.events.is_empty());
        assert_eq!(push.conversation_id, "conversation-large");
        assert_eq!(push.max_conversation_seq, 42);
        assert_eq!(push.delivery_mode, EventEnvelopeDeliveryMode::Ping as i32);
        assert!(push.inline_events_truncated);
        assert_eq!(
            push.user_ids,
            vec!["online-a".to_string(), "online-c".to_string()]
        );
    }
}

#[tokio::test]
async fn recipientless_conversation_ping_coalesces_high_volume_watermarks_before_online_index_read()
{
    let online = Arc::new(MockOnlineStatusReader {
        statuses: HashMap::new(),
        tenant_id: "tenant-a".to_string(),
    });
    let publisher = Arc::new(MockPushTaskPublisher::default());
    let calls = Arc::new(AtomicUsize::new(0));
    let online_user_ids = vec![
        "member-000000".to_string(),
        "member-049999".to_string(),
        "member-099999".to_string(),
    ];
    let handler = test_router(
        online,
        Arc::new(MockConversationOnlineIndexReader {
            user_ids: online_user_ids.clone(),
            calls: calls.clone(),
        }),
        publisher.clone(),
    )
    .with_conversation_ping_coalesce_window(Duration::from_millis(500));
    let ctx: flare_im_server_runtime::context::Ctx = Arc::new(
        Context::with_request_id("req-coalesced-ping")
            .with_trace_id("trace-coalesced-ping")
            .with_tenant_id("tenant-a"),
    );

    handler
        .handle_event(
            &ctx,
            access_gateway::PushEventRequest {
                user_ids: vec![],
                events: vec![],
                options: None,
                conversation_id: "conversation-large".to_string(),
                max_conversation_seq: 41,
                delivery_mode: EventEnvelopeDeliveryMode::Ping as i32,
                inline_events_truncated: true,
            },
        )
        .await
        .expect("first ping should route immediately");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        publisher
            .online
            .lock()
            .expect("online task lock poisoned")
            .iter()
            .map(|(key, _)| key.clone())
            .collect::<Vec<_>>(),
        vec![Some("conversation-large".to_string())],
        "first ping should publish one bulk task for users returned by the online index"
    );
    let online_tasks = publisher
        .online
        .lock()
        .expect("online task lock poisoned")
        .clone();
    let push = access_gateway::PushEventRequest::decode(online_tasks[0].1.push_payload.as_slice())
        .expect("bulk push event should decode");
    assert_eq!(push.user_ids, online_user_ids);

    handler
        .handle_event(
            &ctx,
            access_gateway::PushEventRequest {
                user_ids: vec![],
                events: vec![],
                options: None,
                conversation_id: "conversation-large".to_string(),
                max_conversation_seq: 45,
                delivery_mode: EventEnvelopeDeliveryMode::Ping as i32,
                inline_events_truncated: true,
            },
        )
        .await
        .expect("second ping should be coalesced");

    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "coalesced high-volume ping must not reread the online index immediately"
    );
    assert_eq!(
        publisher
            .online
            .lock()
            .expect("online task lock poisoned")
            .len(),
        1,
        "second ping should only update pending watermark inside coalesce window"
    );

    let key = ConversationPingCoalesceKey::new("tenant-a", "conversation-large");
    let pending = handler
        .conversation_ping_coalescer
        .as_ref()
        .expect("coalescer")
        .take_pending(&key)
        .await
        .expect("trailing ping should be pending");
    assert!(pending.events.is_empty());
    assert_eq!(pending.conversation_id, "conversation-large");
    assert_eq!(pending.max_conversation_seq, 45);
    assert_eq!(
        pending.delivery_mode,
        EventEnvelopeDeliveryMode::Ping as i32
    );
    assert!(pending.inline_events_truncated);
}

#[tokio::test]
async fn unsupported_push_envelope_targets_fail_fast_without_publishing_tasks() {
    for target_type in [
        flare_proto::PushTargetType::All,
        flare_proto::PushTargetType::Devices,
        flare_proto::PushTargetType::Unspecified,
    ] {
        let online = Arc::new(MockOnlineStatusReader {
            statuses: HashMap::new(),
            tenant_id: "tenant-a".to_string(),
        });
        let publisher = Arc::new(MockPushTaskPublisher::default());
        let handler = test_router(
            online,
            Arc::new(MockConversationOnlineIndexReader {
                user_ids: Vec::new(),
                calls: Arc::new(AtomicUsize::new(0)),
            }),
            publisher.clone(),
        );
        let ctx: flare_im_server_runtime::context::Ctx = Arc::new(
            Context::with_request_id("req-unsupported-push-target")
                .with_trace_id("trace-unsupported-push-target")
                .with_tenant_id("tenant-a"),
        );

        let err = handler
            .handle_push_envelope(
                &ctx,
                PushEnvelope {
                    envelope_id: format!("envelope-{target_type:?}"),
                    tenant_id: "tenant-a".to_string(),
                    trace_id: "trace-unsupported-push-target".to_string(),
                    created_at: 1,
                    target_type: target_type as i32,
                    target_user_ids: Vec::new(),
                    target_device_ids: vec!["device-a".to_string()],
                    payload_kind: 0,
                    options: None,
                    payload: None,
                    headers: HashMap::new(),
                },
            )
            .await
            .expect_err("unsupported push target must fail");
        assert!(
            err.to_string().contains("push target type"),
            "unexpected error: {err}"
        );
        assert!(
            publisher
                .online
                .lock()
                .expect("online task lock poisoned")
                .is_empty()
        );
        assert!(
            publisher
                .offline
                .lock()
                .expect("offline task lock poisoned")
                .is_empty()
        );
    }
}

// ---- 按设备判定在线、按设备发离线任务 ----

pub(super) fn tenant_ctx() -> flare_im_server_runtime::context::Ctx {
    Arc::new(Context::root().with_tenant_id("tenant-a"))
}

/// 给定逐设备可达视图与绑定的路由器。
fn device_router(
    reachability: Arc<DeviceReachability>,
    bindings: Arc<MockDeviceBindings>,
    publisher: Arc<MockPushTaskPublisher>,
) -> PushRouterHandler {
    PushRouterHandler::new(
        reachability,
        Arc::new(MockConversationOnlineIndexReader {
            user_ids: Vec::new(),
            calls: Arc::new(AtomicUsize::new(0)),
        }),
        bindings,
        publisher,
    )
}

pub(super) fn text_message(
    conversation_id: &str,
    server_id: &str,
    seq: u64,
    sender_id: &str,
) -> flare_proto::common::Message {
    use flare_proto::common::{MessageContent, TextContent, message_content::Content};
    flare_proto::common::Message {
        conversation_id: conversation_id.to_string(),
        server_id: server_id.to_string(),
        conversation_seq: seq,
        sender_id: sender_id.to_string(),
        content: Some(MessageContent {
            content: Some(Content::Text(TextContent {
                text: "hi".to_string(),
                mentions: Vec::new(),
            })),
        }),
        ..Default::default()
    }
}

pub(super) fn message_request(
    recipients: &[&str],
    message: flare_proto::common::Message,
) -> access_gateway::PushMessageRequest {
    access_gateway::PushMessageRequest {
        user_ids: recipients.iter().map(|user| user.to_string()).collect(),
        messages: vec![message],
        options: None,
    }
}

fn message_event_request(
    recipients: &[&str],
    message: flare_proto::common::Message,
) -> access_gateway::PushEventRequest {
    access_gateway::PushEventRequest {
        user_ids: recipients.iter().map(|user| user.to_string()).collect(),
        conversation_id: message.conversation_id.clone(),
        max_conversation_seq: message.conversation_seq,
        delivery_mode: EventEnvelopeDeliveryMode::PingWithInline as i32,
        inline_events_truncated: false,
        options: None,
        events: vec![flare_proto::common::Event {
            conversation_id: message.conversation_id.clone(),
            conversation_seq: message.conversation_seq,
            r#type: EventType::EventMessage as i32,
            event_id: format!("evt-{}", message.server_id),
            payload: Some(flare_proto::common::event::Payload::Message(message)),
            ..Default::default()
        }],
    }
}

/// 已发布的离线任务，按 (用户, 设备) 排序。
pub(super) fn offline_tasks(publisher: &MockPushTaskPublisher) -> Vec<PushTaskEnvelope> {
    let mut tasks: Vec<PushTaskEnvelope> = publisher
        .offline
        .lock()
        .expect("offline lock")
        .iter()
        .map(|(_, task)| task.clone())
        .collect();
    tasks.sort_by(|left, right| {
        (&left.user_id, &left.device_id).cmp(&(&right.user_id, &right.device_id))
    });
    tasks
}

fn offline_targets(publisher: &MockPushTaskPublisher) -> Vec<(String, String)> {
    offline_tasks(publisher)
        .into_iter()
        .map(|task| (task.user_id, task.device_id))
        .collect()
}

/// 在线任务里的收件人，按发布顺序。
fn online_recipients(publisher: &MockPushTaskPublisher) -> Vec<Vec<String>> {
    publisher
        .online
        .lock()
        .expect("online lock")
        .iter()
        .map(|(_, task)| {
            access_gateway::PushMessageRequest::decode(task.push_payload.as_slice())
                .expect("online payload decodes")
                .user_ids
        })
        .collect()
}

fn pair(user_id: &str, device_id: &str) -> (String, String) {
    (user_id.to_string(), device_id.to_string())
}

/// 这次改动要修的那个缺陷：电脑在线时，同一个人已托管的手机收不到离线推送。
/// 在线任务照发给这个人（电脑要收），手机另外得到一条离线任务。
#[tokio::test]
async fn a_live_desktop_does_not_suppress_the_push_to_a_parked_phone() {
    let publisher = Arc::new(MockPushTaskPublisher::default());
    let handler = device_router(
        Arc::new(DeviceReachability::of(&[(
            "alice",
            "alice-desktop",
            "alice-phone",
        )])),
        // 电脑没有推送绑定，手机有。
        Arc::new(MockDeviceBindings::of(&[("alice", "alice-phone")])),
        publisher.clone(),
    );

    handler
        .handle_message(
            &tenant_ctx(),
            message_request(&["alice"], text_message("conv-1", "m-1", 1, "bob")),
        )
        .await
        .expect("handle_message");

    assert_eq!(
        offline_targets(&publisher),
        vec![pair("alice", "alice-phone")],
        "已托管的手机必须收到离线任务，哪怕电脑在线"
    );
    assert_eq!(
        online_recipients(&publisher),
        vec![vec!["alice".to_string()]]
    );
    // 在线任务不填按设备的字段。
    let online = publisher.online.lock().unwrap();
    let task = &online[0].1;
    assert!(task.device_id.is_empty() && task.collapse_key.is_empty());
    assert!(task.idempotency_key.is_empty());
    assert_eq!(task.alert_class, AlertClass::Unspecified as i32);
    assert_eq!(task.disposition, PushDisposition::Unspecified as i32);
}

/// 在后台、链路保留、却不能自己提示的手机（会话记录里是 `deferred`），而且是这个人唯一的
/// 会话：连接还在，在线任务照发，消息经链路送到；同时路由当场给这台手机发一条离线任务，
/// 不必每条消息都等送达确认超时再交接。可达视图由真实的会话记录解析得出。
#[tokio::test]
async fn a_deferred_phone_gets_the_online_task_and_its_own_offline_task() {
    use crate::infrastructure::online::online_status_service::reachability_from_session_records;

    let record = br#"{"device_id":"alice-phone","device_platform":"ios","gateway_id":"g1","app_state":"deferred"}"#;
    let reachability = DeviceReachability {
        users: HashMap::from([(
            "alice".to_string(),
            reachability_from_session_records(&[record.to_vec()]),
        )]),
        ..Default::default()
    };
    let publisher = Arc::new(MockPushTaskPublisher::default());
    let handler = device_router(
        Arc::new(reachability),
        Arc::new(MockDeviceBindings::of(&[("alice", "alice-phone")])),
        publisher.clone(),
    );

    handler
        .handle_message(
            &tenant_ctx(),
            message_request(&["alice"], text_message("conv-1", "m-1", 1, "bob")),
        )
        .await
        .expect("handle_message");

    assert_eq!(
        online_recipients(&publisher),
        vec![vec!["alice".to_string()]],
        "连接还在，消息照常经链路下发"
    );
    let tasks = offline_tasks(&publisher);
    assert_eq!(tasks.len(), 1, "提示归推送通道，路由时直接推");
    assert_eq!(tasks[0].user_id, "alice");
    assert_eq!(tasks[0].device_id, "alice-phone");
    assert_eq!(tasks[0].disposition, PushDisposition::Loud as i32);
}

/// 同一台手机回到前台（`active`）或换成能自己提示的后台（`standby`）之后由链路负责提示，
/// 不再推。
#[tokio::test]
async fn an_active_or_standby_phone_is_not_pushed() {
    use crate::infrastructure::online::online_status_service::reachability_from_session_records;

    for state in ["active", "standby"] {
        let record = format!(r#"{{"device_id":"alice-phone","app_state":"{state}"}}"#);
        let reachability = DeviceReachability {
            users: HashMap::from([(
                "alice".to_string(),
                reachability_from_session_records(&[record.into_bytes()]),
            )]),
            ..Default::default()
        };
        let publisher = Arc::new(MockPushTaskPublisher::default());
        let handler = device_router(
            Arc::new(reachability),
            Arc::new(MockDeviceBindings::of(&[("alice", "alice-phone")])),
            publisher.clone(),
        );

        handler
            .handle_message(
                &tenant_ctx(),
                message_request(&["alice"], text_message("conv-1", "m-1", 1, "bob")),
            )
            .await
            .expect("handle_message");

        assert_eq!(
            online_recipients(&publisher),
            vec![vec!["alice".to_string()]],
            "{state}"
        );
        assert!(offline_tasks(&publisher).is_empty(), "{state}");
    }
}

/// 活跃的那台设备不推，同一个人另一台没连上的设备照推。
#[tokio::test]
async fn only_the_inactive_devices_of_a_user_are_pushed() {
    let publisher = Arc::new(MockPushTaskPublisher::default());
    let handler = device_router(
        Arc::new(DeviceReachability::of(&[("alice", "phone-a", "")])),
        Arc::new(MockDeviceBindings::of(&[("alice", "phone-a phone-b")])),
        publisher.clone(),
    );

    handler
        .handle_message(
            &tenant_ctx(),
            message_request(&["alice"], text_message("conv-1", "m-1", 1, "bob")),
        )
        .await
        .expect("handle_message");

    assert_eq!(offline_targets(&publisher), vec![pair("alice", "phone-b")]);
}

/// 没有任何推送绑定的人（只用桌面与 Web）一条离线任务都没有：没有通道可推。
#[tokio::test]
async fn a_user_without_push_bindings_gets_no_offline_task() {
    let publisher = Arc::new(MockPushTaskPublisher::default());
    let handler = device_router(
        Arc::new(DeviceReachability::default()),
        Arc::new(MockDeviceBindings::of(&[])),
        publisher.clone(),
    );

    handler
        .handle_message(
            &tenant_ctx(),
            message_request(&["alice"], text_message("conv-1", "m-1", 1, "bob")),
        )
        .await
        .expect("handle_message");

    assert!(offline_targets(&publisher).is_empty());
    assert!(publisher.online.lock().unwrap().is_empty());
}

/// 一台设备一条任务：各有各的设备标识与幂等键，分区键仍是用户。
#[tokio::test]
async fn every_inactive_bound_device_gets_its_own_task() {
    let publisher = Arc::new(MockPushTaskPublisher::default());
    let handler = device_router(
        Arc::new(DeviceReachability::default()),
        Arc::new(MockDeviceBindings::of(&[("carol", "phone tablet")])),
        publisher.clone(),
    );

    handler
        .handle_message(
            &tenant_ctx(),
            message_request(&["carol"], text_message("conv-1", "m-1", 1, "bob")),
        )
        .await
        .expect("handle_message");

    let tasks = offline_tasks(&publisher);
    assert_eq!(
        offline_targets(&publisher),
        vec![pair("carol", "phone"), pair("carol", "tablet")]
    );
    assert_ne!(tasks[0].idempotency_key, tasks[1].idempotency_key);
    assert_eq!(tasks[0].collapse_key, tasks[1].collapse_key);
    assert!(
        publisher
            .offline
            .lock()
            .unwrap()
            .iter()
            .all(|(key, _)| key.as_deref() == Some("carol"))
    );
}

/// 历史事故的回归：过滤只能收窄推送目标，不能收窄在线任务。
/// 设了免打扰的人电脑在线、手机已托管——手机不推，电脑照收。
#[tokio::test]
async fn mute_narrows_the_push_target_but_never_the_online_task() {
    for route in ["message", "event"] {
        let publisher = Arc::new(MockPushTaskPublisher::default());
        let handler = device_router(
            Arc::new(DeviceReachability::of(&[(
                "alice",
                "alice-desktop",
                "alice-phone",
            )])),
            Arc::new(MockDeviceBindings::of(&[("alice", "alice-phone")])),
            publisher.clone(),
        )
        .with_notify_policy(Arc::new(MockNotifyPolicy {
            muted: vec!["alice".to_string()],
            mention_only: Vec::new(),
            participants: None,
            subscribers: Vec::new(),
            fail: false,
            calls: Arc::new(AtomicUsize::new(0)),
        }));
        let message = text_message("conv-1", "m-1", 1, "bob");

        match route {
            "message" => handler
                .handle_message(&tenant_ctx(), message_request(&["alice"], message))
                .await
                .expect("handle_message"),
            _ => handler
                .handle_event(&tenant_ctx(), message_event_request(&["alice"], message))
                .await
                .expect("handle_event"),
        }

        assert!(offline_targets(&publisher).is_empty(), "{route}");
        assert_eq!(
            publisher.online.lock().unwrap().len(),
            1,
            "{route}: 免打扰不得影响在线投递"
        );
    }
}

/// 离线任务带齐按设备投递要用的字段。
#[tokio::test]
async fn offline_tasks_carry_the_per_device_fields() {
    use flare_im_core_contracts::domain::push_policy::conversation_collapse_key;

    let publisher = Arc::new(MockPushTaskPublisher::default());
    let handler = device_router(
        Arc::new(DeviceReachability::default()),
        Arc::new(MockDeviceBindings::of(&[("alice", "alice-phone")])),
        publisher.clone(),
    );

    let before = now_millis();
    handler
        .handle_message(
            &tenant_ctx(),
            message_request(&["alice", "bob"], text_message("conv-1", "m-7", 7, "bob")),
        )
        .await
        .expect("handle_message");
    let after = now_millis();

    let tasks = offline_tasks(&publisher);
    assert_eq!(tasks.len(), 1);
    let task = &tasks[0];
    let collapse_key = conversation_collapse_key("tenant-a", "conv-1");
    assert_eq!(task.tenant_id, "tenant-a");
    assert_eq!(task.user_id, "alice");
    assert_eq!(task.device_id, "alice-phone");
    assert_eq!(task.message_id, "m-7");
    assert_eq!(task.conversation_id, "conv-1");
    assert_eq!(task.collapse_key, collapse_key);
    assert_eq!(task.thread_key, collapse_key);
    assert_eq!(task.alert_class, AlertClass::Normal as i32);
    assert_eq!(task.disposition, PushDisposition::Loud as i32);
    assert_eq!(task.count, 1);
    assert_eq!(task.badge, None, "不带角标：缺省表示不改设备上的角标");
    assert_eq!(task.conversation_seq, 7);
    assert_eq!(
        task.idempotency_key,
        offline_idempotency_key(
            "tenant-a",
            "alice",
            "alice-phone",
            &collapse_key,
            PushDisposition::Loud,
            7,
            "m-7",
        )
    );
    // 上游没给过期时间：响铃的任务 24 小时后过期。
    let expire_at = task.expire_at.expect("offline tasks always expire");
    assert!(
        (before + LOUD_TASK_TTL_MS..=after + LOUD_TASK_TTL_MS).contains(&expire_at),
        "{expire_at}"
    );
    // 载荷已收敛成只含本人。
    let payload = access_gateway::PushMessageRequest::decode(task.push_payload.as_slice())
        .expect("payload decodes");
    assert_eq!(payload.user_ids, vec!["alice".to_string()]);
}

/// 上游给了过期时间就用上游的。
#[tokio::test]
async fn an_upstream_expiry_is_kept() {
    let publisher = Arc::new(MockPushTaskPublisher::default());
    let handler = device_router(
        Arc::new(DeviceReachability::default()),
        Arc::new(MockDeviceBindings::of(&[("alice", "alice-phone")])),
        publisher.clone(),
    );
    let mut request = message_event_request(&["alice"], text_message("conv-1", "m-7", 7, "bob"));
    request.options = Some(access_gateway::PushOptions {
        priority: 8,
        expire_at_ms: 1_999_000_000_000,
        ..Default::default()
    });

    handler
        .handle_event(&tenant_ctx(), request)
        .await
        .expect("handle_event");

    let tasks = offline_tasks(&publisher);
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].expire_at, Some(1_999_000_000_000));
    assert_eq!(tasks[0].priority, 8);
}

/// 同一条消息无论经消息路径还是事件路径路由，同一台设备上算出同一个幂等键：
/// broker 靠它去重，两条路径各推一次设备就会为一条消息响两声。
#[tokio::test]
async fn the_idempotency_key_is_the_same_on_every_route() {
    let mut keys = Vec::new();
    for route in ["message", "event"] {
        let publisher = Arc::new(MockPushTaskPublisher::default());
        let handler = device_router(
            Arc::new(DeviceReachability::default()),
            Arc::new(MockDeviceBindings::of(&[("alice", "alice-phone")])),
            publisher.clone(),
        );
        let message = text_message("conv-1", "m-7", 7, "bob");
        match route {
            "message" => handler
                .handle_message(&tenant_ctx(), message_request(&["alice"], message))
                .await
                .expect("handle_message"),
            _ => handler
                .handle_event(&tenant_ctx(), message_event_request(&["alice"], message))
                .await
                .expect("handle_event"),
        }
        let tasks = offline_tasks(&publisher);
        assert_eq!(tasks.len(), 1, "{route}");
        keys.push(tasks[0].idempotency_key.clone());
    }
    assert_eq!(keys[0], keys[1]);
}

#[test]
fn idempotency_keys_are_stable_hex_digests_of_every_part() {
    let key = |tenant: &str, user: &str, device: &str, disposition, seq, message: &str| {
        offline_idempotency_key(tenant, user, device, "c:key", disposition, seq, message)
    };
    let base = key("t", "u", "d", PushDisposition::Loud, 7, "m");
    assert_eq!(base.len(), 64);
    assert!(
        base.bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)),
        "{base}"
    );
    assert_eq!(base, key("t", "u", "d", PushDisposition::Loud, 7, "m"));
    for other in [
        key("t2", "u", "d", PushDisposition::Loud, 7, "m"),
        key("t", "u2", "d", PushDisposition::Loud, 7, "m"),
        key("t", "u", "d2", PushDisposition::Loud, 7, "m"),
        key("t", "u", "d", PushDisposition::Quiet, 7, "m"),
        key("t", "u", "d", PushDisposition::Loud, 8, "m"),
        key("t", "u", "d", PushDisposition::Loud, 7, "m2"),
        offline_idempotency_key("t", "u", "d", "c:other", PushDisposition::Loud, 7, "m"),
    ] {
        assert_ne!(base, other);
    }
    // 分隔符参与摘要：相邻两段怎么切都不会撞。
    assert_ne!(
        key("t", "ab", "c", PushDisposition::Loud, 7, "m"),
        key("t", "a", "bc", PushDisposition::Loud, 7, "m")
    );
}

/// 被点到名的人按「点名」提示，其他人按普通消息；两者都响铃。
#[tokio::test]
async fn a_named_recipient_is_alerted_as_a_mention() {
    use flare_proto::common::{MessageContent, TextContent, message_content::Content};

    let publisher = Arc::new(MockPushTaskPublisher::default());
    let handler = device_router(
        Arc::new(DeviceReachability::default()),
        Arc::new(MockDeviceBindings::default()),
        publisher.clone(),
    );
    let mut message = text_message("conv-1", "m-1", 1, "bob");
    message.content = Some(MessageContent {
        content: Some(Content::Text(TextContent {
            text: "@alice 看一下".to_string(),
            mentions: vec![flare_proto::common::Mention {
                r#type: flare_proto::common::MentionType::User as i32,
                user_id: "alice".to_string(),
                ..Default::default()
            }],
        })),
    });

    handler
        .handle_event(
            &tenant_ctx(),
            message_event_request(&["alice", "dave"], message),
        )
        .await
        .expect("handle_event");

    let tasks = offline_tasks(&publisher);
    assert_eq!(tasks.len(), 2);
    assert_eq!(tasks[0].user_id, "alice");
    assert_eq!(tasks[0].alert_class, AlertClass::Mention as i32);
    assert_eq!(tasks[1].user_id, "dave");
    assert_eq!(tasks[1].alert_class, AlertClass::Normal as i32);
    assert!(
        tasks
            .iter()
            .all(|task| task.disposition == PushDisposition::Loud as i32)
    );
}

/// 富文本的提及解析不出来：推送照发（不吞），但等级不升到「点名」——
/// 点名会绕过响铃节制，拿不准不能升。
#[tokio::test]
async fn an_unparsed_mention_does_not_raise_the_alert_class() {
    use flare_proto::common::{MessageContent, message_content::Content};

    let publisher = Arc::new(MockPushTaskPublisher::default());
    let handler = device_router(
        Arc::new(DeviceReachability::default()),
        Arc::new(MockDeviceBindings::default()),
        publisher.clone(),
    )
    .with_notify_policy(Arc::new(MockNotifyPolicy {
        muted: Vec::new(),
        mention_only: vec!["alice".to_string()],
        participants: None,
        subscribers: Vec::new(),
        fail: false,
        calls: Arc::new(AtomicUsize::new(0)),
    }));
    let mut message = text_message("conv-1", "m-1", 1, "bob");
    message.content = Some(MessageContent {
        content: Some(Content::RichText(Default::default())),
    });

    handler
        .handle_event(&tenant_ctx(), message_event_request(&["alice"], message))
        .await
        .expect("handle_event");

    let tasks = offline_tasks(&publisher);
    assert_eq!(tasks.len(), 1, "拿不准是否点名时「只接收@我」照常放行");
    assert_eq!(tasks[0].alert_class, AlertClass::Normal as i32);
}

/// 只计角标、不响铃的通知类消息：静默等级，处置是静默更新。
#[tokio::test]
async fn a_silent_notice_is_delivered_quietly() {
    use flare_proto::common::{MessageContent, NotificationContent, message_content::Content};

    let publisher = Arc::new(MockPushTaskPublisher::default());
    let handler = device_router(
        Arc::new(DeviceReachability::default()),
        Arc::new(MockDeviceBindings::default()),
        publisher.clone(),
    );
    let mut message = text_message("conv-1", "m-1", 1, "system");
    message.content = Some(MessageContent {
        content: Some(Content::Notification(NotificationContent {
            show_badge: true,
            play_sound: false,
            ..Default::default()
        })),
    });

    let before = now_millis();
    handler
        .handle_message(&tenant_ctx(), message_request(&["alice"], message))
        .await
        .expect("handle_message");
    let after = now_millis();

    let tasks = offline_tasks(&publisher);
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].alert_class, AlertClass::Silent as i32);
    assert_eq!(tasks[0].disposition, PushDisposition::Quiet as i32);
    // 上游没给过期时间：不响铃的任务十分钟后过期。
    let expire_at = tasks[0].expire_at.expect("offline tasks always expire");
    assert!(
        (before + QUIET_TASK_TTL_MS..=after + QUIET_TASK_TTL_MS).contains(&expire_at),
        "{expire_at}"
    );
}

/// 上游没给过期时间时，响铃与摘要活 24 小时；修正设备上已有通知或角标的那几种只活十分钟。
#[test]
fn the_default_expiry_follows_the_disposition() {
    for disposition in [PushDisposition::Loud, PushDisposition::Digest] {
        assert_eq!(
            default_task_ttl_ms(disposition),
            24 * 60 * 60 * 1000,
            "{disposition:?}"
        );
    }
    for disposition in [
        PushDisposition::Quiet,
        PushDisposition::Clear,
        PushDisposition::BadgeOnly,
        PushDisposition::RecallReplace,
    ] {
        assert_eq!(
            default_task_ttl_ms(disposition),
            10 * 60 * 1000,
            "{disposition:?}"
        );
    }
}

fn counted(metrics: &PushServerMetrics, disposition: PushDisposition) -> u64 {
    metrics
        .offline_tasks_total
        .with_label_values(&[disposition_label(disposition)])
        .get()
}

/// 发出去的离线任务按处置计数，一台设备一条；没发出去的不计。
#[tokio::test]
async fn emitted_offline_tasks_are_counted_by_disposition() {
    use flare_proto::common::{MessageContent, NotificationContent, message_content::Content};

    let metrics = Arc::new(PushServerMetrics::new());
    let bindings = || {
        Arc::new(MockDeviceBindings::of(&[
            ("alice", "alice-phone alice-tablet"),
            ("bob", "bob-phone"),
        ]))
    };
    let handler = device_router(
        Arc::new(DeviceReachability::default()),
        bindings(),
        Arc::new(MockPushTaskPublisher::default()),
    )
    .with_metrics(metrics.clone());

    handler
        .handle_message(
            &tenant_ctx(),
            message_request(&["alice", "bob"], text_message("conv-1", "m-1", 1, "carol")),
        )
        .await
        .expect("handle_message");
    let mut notice = text_message("conv-1", "m-2", 2, "system");
    notice.content = Some(MessageContent {
        content: Some(Content::Notification(NotificationContent {
            show_badge: true,
            play_sound: false,
            ..Default::default()
        })),
    });
    handler
        .handle_message(&tenant_ctx(), message_request(&["alice"], notice))
        .await
        .expect("handle_message");

    assert_eq!(counted(&metrics, PushDisposition::Loud), 3);
    assert_eq!(counted(&metrics, PushDisposition::Quiet), 2);

    let unpublished = Arc::new(PushServerMetrics::new());
    device_router(
        Arc::new(DeviceReachability::default()),
        bindings(),
        Arc::new(MockPushTaskPublisher {
            fail_offline: true,
            ..Default::default()
        }),
    )
    .with_metrics(unpublished.clone())
    .handle_message(
        &tenant_ctx(),
        message_request(&["bob"], text_message("conv-1", "m-3", 3, "carol")),
    )
    .await
    .expect_err("broker outage");
    assert_eq!(counted(&unpublished, PushDisposition::Loud), 0);
}

/// 自己发的消息不该让自己的另一台设备响：以前靠「发送者此刻在线」隐含地挡住，
/// 按设备判定之后得明说。在线任务照发给发送者，他的其他设备靠它同步。
#[tokio::test]
async fn the_sender_is_not_pushed_their_own_message() {
    let publisher = Arc::new(MockPushTaskPublisher::default());
    let handler = device_router(
        Arc::new(DeviceReachability::of(&[(
            "alice",
            "alice-desktop",
            "alice-phone",
        )])),
        Arc::new(MockDeviceBindings::of(&[
            ("alice", "alice-phone"),
            ("bob", "bob-phone"),
        ])),
        publisher.clone(),
    );

    handler
        .handle_message(
            &tenant_ctx(),
            message_request(&["alice", "bob"], text_message("conv-1", "m-1", 1, "alice")),
        )
        .await
        .expect("handle_message");

    assert_eq!(offline_targets(&publisher), vec![pair("bob", "bob-phone")]);
    assert_eq!(
        online_recipients(&publisher),
        vec![vec!["alice".to_string()]]
    );
}

/// 绑定所在的 Redis 不可用：这次不推，但在线任务照发、整条记录不算失败。
/// 绑定只是推送这一路的依赖，不能因为它把在线投递一起拖下水。
#[tokio::test]
async fn an_unavailable_binding_registry_never_blocks_the_online_task() {
    let publisher = Arc::new(MockPushTaskPublisher::default());
    let metrics = Arc::new(PushServerMetrics::new());
    let handler = device_router(
        Arc::new(DeviceReachability::of(&[("alice", "alice-desktop", "")])),
        Arc::new(MockDeviceBindings {
            fail: true,
            ..Default::default()
        }),
        publisher.clone(),
    )
    .with_metrics(metrics.clone());

    handler
        .handle_message(
            &tenant_ctx(),
            message_request(&["alice", "bob"], text_message("conv-1", "m-1", 1, "carol")),
        )
        .await
        .expect("binding failure must not fail the record");

    assert!(offline_targets(&publisher).is_empty());
    assert_eq!(
        online_recipients(&publisher),
        vec![vec!["alice".to_string()]]
    );
    assert_eq!(metrics.binding_lookup_failures_total.get(), 1);
}

/// 设备可达状态查不到时整条记录报可重试错误，什么都不发：按连接发在线任务的路径
/// 不知道谁连着，发一半比不发更难收拾。
#[tokio::test]
async fn a_failed_reachability_lookup_fails_the_record_before_anything_is_published() {
    let publisher = Arc::new(MockPushTaskPublisher::default());
    let handler = device_router(
        Arc::new(DeviceReachability {
            fail: true,
            ..Default::default()
        }),
        Arc::new(MockDeviceBindings::default()),
        publisher.clone(),
    );

    let error = handler
        .handle_message(
            &tenant_ctx(),
            message_request(&["alice"], text_message("conv-1", "m-1", 1, "bob")),
        )
        .await
        .expect_err("reachability failure fails the record");

    assert!(error.is_retryable());
    assert!(publisher.online.lock().unwrap().is_empty());
    assert!(publisher.offline.lock().unwrap().is_empty());
}

/// 只推在线的载荷（已读回执、纯 ping）既不读设备可达状态也不读绑定。
#[tokio::test]
async fn online_only_events_read_neither_reachability_nor_bindings() {
    let publisher = Arc::new(MockPushTaskPublisher::default());
    let reachability = Arc::new(DeviceReachability::default());
    let bindings = Arc::new(MockDeviceBindings::default());
    let handler = device_router(reachability.clone(), bindings.clone(), publisher.clone());
    let receipt = access_gateway::PushEventRequest {
        user_ids: vec!["alice".to_string()],
        events: vec![flare_proto::common::Event {
            r#type: EventType::EventReadReceipt as i32,
            conversation_id: "conv-1".to_string(),
            ..Default::default()
        }],
        ..Default::default()
    };

    handler
        .handle_event(&tenant_ctx(), receipt)
        .await
        .expect("handle_event");

    assert_eq!(publisher.online.lock().unwrap().len(), 1);
    assert!(publisher.offline.lock().unwrap().is_empty());
    assert_eq!(reachability.reads.load(Ordering::SeqCst), 0);
    assert_eq!(bindings.batch_reads.load(Ordering::SeqCst), 0);
}

/// 会话广播之后的补推同样按设备：连着的成员若有一台已托管的手机，手机照推；
/// 在线任务只有那一条广播，不会因为把全体成员交下去而重复。
#[tokio::test]
async fn the_conversation_broadcast_pushes_the_parked_phone_of_a_connected_member() {
    let publisher = Arc::new(MockPushTaskPublisher::default());
    let handler = device_router(
        Arc::new(DeviceReachability::of(&[(
            "alice",
            "alice-desktop",
            "alice-phone",
        )])),
        Arc::new(MockDeviceBindings::of(&[
            ("alice", "alice-phone"),
            ("bob", "bob-phone"),
        ])),
        publisher.clone(),
    )
    .with_notify_policy(Arc::new(MockNotifyPolicy {
        muted: Vec::new(),
        mention_only: Vec::new(),
        participants: Some(HashMap::from([
            ("alice".to_string(), NotifyPreference::default()),
            ("bob".to_string(), NotifyPreference::default()),
            ("carol".to_string(), NotifyPreference::default()),
        ])),
        subscribers: Vec::new(),
        fail: false,
        calls: Arc::new(AtomicUsize::new(0)),
    }));

    // 读扩散：收件人为空，只带会话。carol 是发送者。
    handler
        .handle_event(
            &tenant_ctx(),
            message_event_request(&[], text_message("conv-big", "m-3", 3, "carol")),
        )
        .await
        .expect("handle_event");

    assert_eq!(
        offline_targets(&publisher),
        vec![pair("alice", "alice-phone"), pair("bob", "bob-phone")]
    );
    assert_eq!(
        publisher.online.lock().unwrap().len(),
        1,
        "在线侧只应有那条会话广播任务"
    );
}

/// 不属于任何会话的推送（系统通知）不带合并键：共用一个键的话互不相干的通知会互相覆盖。
#[tokio::test]
async fn a_conversationless_push_is_not_collapsed() {
    let publisher = Arc::new(MockPushTaskPublisher::default());
    let handler = device_router(
        Arc::new(DeviceReachability::default()),
        Arc::new(MockDeviceBindings::default()),
        publisher.clone(),
    );
    let envelope = PushEnvelope {
        envelope_id: "env-9".into(),
        tenant_id: "tenant-a".into(),
        target_type: flare_proto::PushTargetType::Users as i32,
        target_user_ids: vec!["alice".into()],
        payload_kind: flare_proto::PushPayloadKind::Notification as i32,
        payload: Some(push_envelope::Payload::Notification(NotificationPayload {
            notification_id: "n-1".into(),
            title: "标题".into(),
            body: "正文".into(),
            ..Default::default()
        })),
        ..Default::default()
    };

    handler
        .handle_push_envelope(&tenant_ctx(), envelope)
        .await
        .expect("handle_push_envelope");

    let tasks = offline_tasks(&publisher);
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].device_id, phone("alice"));
    assert!(tasks[0].collapse_key.is_empty() && tasks[0].thread_key.is_empty());
    assert_eq!(tasks[0].alert_class, AlertClass::Normal as i32);
    assert_eq!(tasks[0].disposition, PushDisposition::Loud as i32);
    assert_eq!(tasks[0].conversation_seq, 0);
    assert_eq!(tasks[0].idempotency_key.len(), 64);
}

/// 在线任务的名单只由连接决定。这个函数的参数里没有通知偏好，这里把三种发法各走一遍。
#[test]
fn online_recipients_depend_on_sessions_only() {
    let users = vec!["live".to_string(), "parked".to_string(), "gone".to_string()];
    let reachability = HashMap::from([
        ("live".to_string(), {
            let mut reach = UserReachability::offline();
            reach.record_session("desktop", false);
            reach
        }),
        ("parked".to_string(), {
            let mut reach = UserReachability::offline();
            reach.record_session("phone", true);
            reach
        }),
    ]);

    assert_eq!(
        online_task_recipients(&users, &reachability, OnlineLeg::Connected),
        vec!["live".to_string(), "parked".to_string()],
        "已托管但连接还在的设备仍然收在线任务"
    );
    assert_eq!(
        online_task_recipients(&users, &reachability, OnlineLeg::Everyone),
        users
    );
    assert!(online_task_recipients(&users, &reachability, OnlineLeg::AlreadyBroadcast).is_empty());
}

#[test]
fn push_devices_are_the_bound_devices_that_are_not_live() {
    let bound: BoundDevices = vec!["phone".to_string(), "tablet".to_string()].into();
    let mut reach = UserReachability::offline();
    reach.record_session("phone", false);
    reach.record_session("tablet", true);
    reach.record_session("desktop", false);

    assert_eq!(devices_to_push(&bound, Some(&reach)), vec!["tablet"]);
    assert_eq!(devices_to_push(&bound, None), vec!["phone", "tablet"]);
    let none: BoundDevices = Vec::new().into();
    assert!(devices_to_push(&none, Some(&reach)).is_empty());
}

#[test]
fn preferences_suppress_only_when_known() {
    let muted = NotifyPreference {
        muted: true,
        mention_only: false,
    };
    let mention_only = NotifyPreference {
        muted: false,
        mention_only: true,
    };
    assert!(push_suppressed_by_preference(muted, true).is_some());
    assert!(push_suppressed_by_preference(mention_only, false).is_some());
    assert!(push_suppressed_by_preference(mention_only, true).is_none());
    assert!(push_suppressed_by_preference(NotifyPreference::default(), false).is_none());

    let resolved = PreferenceLookup::Resolved(HashMap::from([("member".to_string(), muted)]));
    assert_eq!(resolved.preference_of("member"), muted);
    assert_eq!(
        resolved.preference_of("stranger"),
        NotifyPreference::default()
    );
    assert!(!resolved.is_known_non_member("member"));
    assert!(resolved.is_known_non_member("stranger"));
    // 查询失败时什么都不知道：既不抑制，也不能断定谁不是成员。
    assert_eq!(
        PreferenceLookup::Unavailable.preference_of("member"),
        NotifyPreference::default()
    );
    assert!(!PreferenceLookup::Unavailable.is_known_non_member("stranger"));
}

#[test]
fn alert_facts_describe_the_message_that_will_be_shown() {
    let message = text_message("conv-1", "m-7", 7, "bob");
    let facts = alert_facts(
        PushTaskPayloadKind::Message as i32,
        &message_request(&["alice"], message.clone()).encode_to_vec(),
    );
    assert_eq!(facts.class, AlertClass::Normal);
    assert_eq!(facts.conversation_seq, 7);
    assert_eq!(facts.message_id, "m-7");
    assert_eq!(facts.sender_id, "bob");
    assert!(!facts.mentions.names("alice"));

    // 事件路径：seq 取事件的，消息标识仍是消息自己的。
    let mut request = message_event_request(&["alice"], message);
    request.events[0].conversation_seq = 9;
    let facts = alert_facts(PushTaskPayloadKind::Event as i32, &request.encode_to_vec());
    assert_eq!(facts.class, AlertClass::Normal);
    assert_eq!(facts.conversation_seq, 9);
    assert_eq!(facts.message_id, "m-7");
}

#[test]
fn payloads_that_do_not_alert_have_no_alert_class() {
    let receipt = access_gateway::PushEventRequest {
        events: vec![flare_proto::common::Event {
            r#type: EventType::EventReadReceipt as i32,
            payload: Some(flare_proto::common::event::Payload::Message(text_message(
                "conv-1", "m-1", 1, "bob",
            ))),
            ..Default::default()
        }],
        ..Default::default()
    };
    for (kind, payload) in [
        (PushTaskPayloadKind::Event, receipt.encode_to_vec()),
        (PushTaskPayloadKind::Event, vec![0xff, 0xff, 0xff]),
        (PushTaskPayloadKind::Message, vec![0xff, 0xff, 0xff]),
        (PushTaskPayloadKind::Message, Vec::new()),
        (PushTaskPayloadKind::Ack, Vec::new()),
        (PushTaskPayloadKind::Capability, Vec::new()),
        (PushTaskPayloadKind::Unspecified, Vec::new()),
    ] {
        assert!(
            !class_alerts(alert_facts(kind as i32, &payload).class),
            "{kind:?}"
        );
    }
    // 通知与自定义推送没有消息体，按普通消息提示。
    for kind in [
        PushTaskPayloadKind::Notification,
        PushTaskPayloadKind::Custom,
    ] {
        let facts = alert_facts(kind as i32, &[]);
        assert_eq!(facts.class, AlertClass::Normal, "{kind:?}");
        assert_eq!(facts.conversation_seq, 0);
        assert!(facts.sender_id.is_empty() && facts.message_id.is_empty());
    }
}
