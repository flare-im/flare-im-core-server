use super::*;
use crate::domain::aggregate::PushEnvelopeContent;
use crate::infrastructure::adapters::fixtures;
use async_trait::async_trait;
use flare_im_core_contracts::domain::push_task::{
    AlertClass, PushDisposition, PushTask, PushTaskPayloadKind,
};
use flare_im_server_runtime::Context;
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
    pub(super) app_id: String,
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

    fn default_app_id(&self) -> &str {
        &self.app_id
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

    fn default_app_id(&self) -> &str {
        "app-a"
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
        _app_id: &str,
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
        _app_id: &str,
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
        Arc::new(GatewayPushPayloadCodec),
    )
}

#[test]
fn missing_or_noncanonical_app_cannot_be_replaced_by_deployment_default() {
    let handler = test_router(
        Arc::new(MockOnlineStatusReader {
            statuses: HashMap::new(),
            app_id: "0".into(),
        }),
        Arc::new(MockConversationOnlineIndexReader {
            user_ids: Vec::new(),
            calls: Arc::new(AtomicUsize::new(0)),
        }),
        Arc::new(MockPushTaskPublisher::default()),
    );
    for app in [None, Some("default"), Some(" t1"), Some("t1:other")] {
        let mut ctx = Context::root();
        if let Some(app) = app {
            ctx = ctx.with_app_id(app);
        }
        let ctx = Arc::new(ctx);
        assert_eq!(
            handler.request_app_id(&ctx).unwrap_err().code(),
            Some(ErrorCode::PermissionDenied)
        );
    }
    let scoped = Arc::new(Context::root().with_app_id("t1"));
    assert_eq!(handler.request_app_id(&scoped).unwrap(), "t1");
}

#[tokio::test]
async fn push_envelope_app_must_equal_routing_context() {
    let handler = test_router(
        Arc::new(MockOnlineStatusReader {
            statuses: HashMap::new(),
            app_id: "0".into(),
        }),
        Arc::new(MockConversationOnlineIndexReader {
            user_ids: Vec::new(),
            calls: Arc::new(AtomicUsize::new(0)),
        }),
        Arc::new(MockPushTaskPublisher::default()),
    );
    let ctx = Arc::new(Context::root().with_app_id("t1"));
    let envelope = PushEnvelope {
        app_id: "t2".into(),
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
            app_id: "0".into(),
        }),
        Arc::new(MockConversationOnlineIndexReader {
            user_ids: Vec::new(),
            calls: Arc::new(AtomicUsize::new(0)),
        }),
        publisher.clone(),
    );
    let gateway_request = fixtures::capability_request(&["u1", "u2"], 9, 1_730_000_060_000);
    let envelope = PushEnvelope {
        envelope_id: "env-1".into(),
        app_id: "t1".into(),
        target_type: PushTargetType::Users,
        target_user_ids: vec!["u1".into(), "u2".into()],
        priority: 9,
        expire_at: Some(1_730_000_060_000),
        content: Some(PushEnvelopeContent {
            kind: PushTaskPayloadKind::Capability,
            message_id: "d-1".into(),
            gateway_request: gateway_request.clone(),
        }),
        ..Default::default()
    };
    let ctx = Arc::new(Context::root().with_app_id("t1"));
    handler.handle_push_envelope(&ctx, envelope).await.unwrap();

    assert!(publisher.offline.lock().unwrap().is_empty());
    let online = publisher.online.lock().unwrap();
    assert_eq!(online.len(), 1);
    let task = &online[0].1;
    assert_eq!(task.app_id, "t1");
    assert_eq!(task.message_id, "d-1");
    assert_eq!(task.payload_kind, PushTaskPayloadKind::Capability);
    // 收件人没变，重写后的载荷与原载荷逐字节相同。
    assert_eq!(task.push_payload, gateway_request);
    assert_eq!(task.priority, 9);
    assert_eq!(task.expire_at, Some(1_730_000_060_000));
}

#[derive(Default)]
pub(super) struct MockPushTaskPublisher {
    pub(super) online: Mutex<Vec<(Option<String>, PushTask)>>,
    pub(super) offline: Mutex<Vec<(Option<String>, PushTask)>>,
    /// 每条离线任务走的优先级通道，与 `offline` 一一对应。
    pub(super) offline_lanes: Mutex<Vec<OfflineLane>>,
    /// 模拟 broker 不可用：离线任务发布失败。
    pub(super) fail_offline: bool,
}

impl MockPushTaskPublisher {
    /// 发出的离线任务，连同它们的通道。
    pub(super) fn offline_with_lanes(&self) -> Vec<(PushTask, OfflineLane)> {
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
        task: PushTask,
    ) -> Result<()> {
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
        task: PushTask,
    ) -> Result<()> {
        if self.fail_offline {
            return Err(flare_im_server_runtime::error::FlareError::system(
                "mq publish failed",
            ));
        }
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
        crate::domain::ports::ParticipantPage,
        flare_im_server_runtime::error::FlareError,
    > {
        Ok(crate::domain::ports::ParticipantPage::default())
    }
}

/// 造一个「一在线一离线」的场景，返回 (离线任务的用户列表, 在线任务条数, 策略查询次数)。
async fn run_targeted_push(muted: Vec<String>, fail: bool) -> (Vec<String>, usize, usize) {
    let online = Arc::new(MockOnlineStatusReader {
        statuses: HashMap::from([
            ("user-online".to_string(), true),
            ("user-offline".to_string(), false),
        ]),
        app_id: "app-a".to_string(),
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

    let ctx = Arc::new(Context::root().with_app_id("app-a"));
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
                app_id: "app-a",
                priority: 5,
                expire_at: None,
                push_payload: &mobile_message_payload_fixture(),
                headers: &headers,
                payload_kind: PushTaskPayloadKind::Message,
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
            app_id: "app-a".to_string(),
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
    let req = EventPushRequest {
        user_ids: Vec::new(),
        events: vec![flare_im_core_protocol_grpc_types::common::Event {
            conversation_id: "conversation-large".to_string(),
            conversation_seq: 3,
            r#type: EventType::EventMessage as i32,
            payload: Some(
                flare_im_core_protocol_grpc_types::common::event::Payload::Message(
                    flare_im_core_protocol_grpc_types::common::Message {
                        conversation_id: "conversation-large".to_string(),
                        server_id: "m-3".to_string(),
                        ..Default::default()
                    },
                ),
            ),
            ..Default::default()
        }],
        conversation_id: "conversation-large".to_string(),
        max_conversation_seq: 3,
        delivery_mode: EventDeliveryMode::PingWithInline,
        inline_events_truncated: false,
        options: None,
    };

    let ctx = Arc::new(Context::root().with_app_id("app-a"));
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
async fn all_push_routes_preserve_request_app_instead_of_deployment_default() {
    for route in ["message", "targeted_event", "online_index", "broadcast"] {
        let publisher = Arc::new(MockPushTaskPublisher::default());
        let handler = test_router(
            Arc::new(MockOnlineStatusReader {
                statuses: HashMap::new(),
                app_id: "0".to_string(),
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
        for app in ["app-a", "app-b"] {
            let ctx = Arc::new(Context::root().with_app_id(app));
            let request = EventPushRequest {
                conversation_id: "conversation-large".to_string(),
                events: vec![flare_im_core_protocol_grpc_types::common::Event {
                    conversation_id: "conversation-large".to_string(),
                    r#type: EventType::EventMessage as i32,
                    payload: Some(
                        flare_im_core_protocol_grpc_types::common::event::Payload::Message(
                            flare_im_core_protocol_grpc_types::common::Message::default(),
                        ),
                    ),
                    ..Default::default()
                }],
                ..Default::default()
            };
            match route {
                "message" => handler
                    .handle_message(
                        &ctx,
                        MessagePushRequest {
                            user_ids: vec!["same-user".to_string()],
                            messages: vec![
                                flare_im_core_protocol_grpc_types::common::Message::default(),
                            ],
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
                assert_eq!(offline.len(), 1, "offline fanout retains app too");
            }
            for (_, task) in online.into_iter().chain(offline) {
                assert_eq!(task.app_id, app, "{route}");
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
    mentions: Vec<flare_im_core_protocol_grpc_types::common::Mention>,
) -> Vec<String> {
    use flare_im_core_protocol_grpc_types::common::{
        Message, MessageContent, TextContent, message_content::Content,
    };

    let publisher = Arc::new(MockPushTaskPublisher::default());
    let handler = test_router(
        Arc::new(MockOnlineStatusReader {
            statuses: HashMap::from([("user-offline".to_string(), false)]),
            app_id: "app-a".to_string(),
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

    let req = EventPushRequest {
        user_ids: vec!["user-offline".to_string()],
        events: vec![flare_im_core_protocol_grpc_types::common::Event {
            conversation_id: "conversation-group".to_string(),
            conversation_seq: 9,
            r#type: EventType::EventMessage as i32,
            payload: Some(
                flare_im_core_protocol_grpc_types::common::event::Payload::Message(Message {
                    conversation_id: "conversation-group".to_string(),
                    server_id: "m-9".to_string(),
                    content: Some(MessageContent {
                        content: Some(Content::Text(TextContent {
                            text: text.to_string(),
                            mentions,
                        })),
                    }),
                    ..Default::default()
                }),
            ),
            ..Default::default()
        }],
        conversation_id: "conversation-group".to_string(),
        max_conversation_seq: 9,
        delivery_mode: EventDeliveryMode::PingWithInline,
        inline_events_truncated: false,
        options: None,
    };

    let ctx = Arc::new(Context::root().with_app_id("app-a"));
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
            app_id: "app-a".to_string(),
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

    let ctx = Arc::new(Context::root().with_app_id("app-a"));
    let headers = HashMap::new();
    handler
        .publish_targeted_tasks(
            &ctx,
            &["user-offline".to_string()],
            &HashMap::new(),
            PushTaskTemplate {
                message_id: "m-1",
                conversation_id: "conversation-1",
                app_id: "app-a",
                priority: 5,
                expire_at: None,
                push_payload: &mobile_message_payload_fixture(),
                headers: &headers,
                payload_kind: PushTaskPayloadKind::Message,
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
        vec![flare_im_core_protocol_grpc_types::common::Mention {
            r#type: flare_im_core_protocol_grpc_types::common::MentionType::User as i32,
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
        vec![flare_im_core_protocol_grpc_types::common::Mention {
            r#type: flare_im_core_protocol_grpc_types::common::MentionType::All as i32,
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
            app_id: "app-a".to_string(),
        }),
        Arc::new(MockConversationOnlineIndexReader {
            user_ids: Vec::new(),
            calls: Arc::new(AtomicUsize::new(0)),
        }),
        publisher.clone(),
    );

    let ctx = Arc::new(Context::root().with_app_id("app-a"));
    let req = EventPushRequest {
        user_ids: vec!["user-online".to_string(), "user-offline".to_string()],
        events: vec![flare_im_core_protocol_grpc_types::common::Event {
            conversation_id: "conversation-group".to_string(),
            conversation_seq: 7,
            r#type: EventType::EventMessage as i32,
            payload: Some(
                flare_im_core_protocol_grpc_types::common::event::Payload::Message(
                    flare_im_core_protocol_grpc_types::common::Message {
                        conversation_id: "conversation-group".to_string(),
                        server_id: "m-7".to_string(),
                        ..Default::default()
                    },
                ),
            ),
            ..Default::default()
        }],
        conversation_id: "conversation-group".to_string(),
        max_conversation_seq: 7,
        delivery_mode: EventDeliveryMode::PingWithInline,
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
    use flare_im_core_protocol_grpc_types::common::{
        Event, Message, MessageContent, NotificationContent, event::Payload,
        message_content::Content,
    };
    let publisher = Arc::new(MockPushTaskPublisher::default());
    let calls = Arc::new(AtomicUsize::new(0));
    let handler = test_router(
        Arc::new(MockOnlineStatusReader {
            statuses: HashMap::from([("recipient".into(), false)]),
            app_id: "app-a".into(),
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
    let req = EventPushRequest {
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
        .handle_event(&Arc::new(Context::root().with_app_id("app-a")), req)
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
        app_id: "app-a".to_string(),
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
                app_id: "app-a",
                priority: 5,
                expire_at: None,
                push_payload: &mobile_message_payload_fixture(),
                headers: &headers,
                payload_kind: PushTaskPayloadKind::Message,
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
        app_id: "app-a".to_string(),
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
            .with_app_id("app-a"),
    );

    handler
        .handle_event(
            &ctx,
            EventPushRequest {
                user_ids: vec![],
                events: vec![],
                options: None,
                conversation_id: "conversation-large".to_string(),
                max_conversation_seq: 42,
                delivery_mode: EventDeliveryMode::Ping,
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
        assert_eq!(task.app_id, "app-a");
        let push = GatewayPushPayloadCodec
            .decode_event(task.push_payload.as_slice())
            .expect("push event request should decode");
        assert!(push.events.is_empty());
        assert_eq!(push.conversation_id, "conversation-large");
        assert_eq!(push.max_conversation_seq, 42);
        assert_eq!(push.delivery_mode, EventDeliveryMode::Ping);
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
        app_id: "app-a".to_string(),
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
            .with_app_id("app-a"),
    );

    handler
        .handle_event(
            &ctx,
            EventPushRequest {
                user_ids: vec![],
                events: vec![],
                options: None,
                conversation_id: "conversation-large".to_string(),
                max_conversation_seq: 41,
                delivery_mode: EventDeliveryMode::Ping,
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
    let push = GatewayPushPayloadCodec
        .decode_event(online_tasks[0].1.push_payload.as_slice())
        .expect("bulk push event should decode");
    assert_eq!(push.user_ids, online_user_ids);

    handler
        .handle_event(
            &ctx,
            EventPushRequest {
                user_ids: vec![],
                events: vec![],
                options: None,
                conversation_id: "conversation-large".to_string(),
                max_conversation_seq: 45,
                delivery_mode: EventDeliveryMode::Ping,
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

    let key = ConversationPingCoalesceKey::new("app-a", "conversation-large");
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
    assert_eq!(pending.delivery_mode, EventDeliveryMode::Ping);
    assert!(pending.inline_events_truncated);
}

#[tokio::test]
async fn unsupported_push_envelope_targets_fail_fast_without_publishing_tasks() {
    for target_type in [
        PushTargetType::All,
        PushTargetType::Devices,
        PushTargetType::Unspecified,
    ] {
        let online = Arc::new(MockOnlineStatusReader {
            statuses: HashMap::new(),
            app_id: "app-a".to_string(),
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
                .with_app_id("app-a"),
        );

        let err = handler
            .handle_push_envelope(
                &ctx,
                PushEnvelope {
                    envelope_id: format!("envelope-{target_type:?}"),
                    app_id: "app-a".to_string(),
                    target_type,
                    ..Default::default()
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

pub(super) fn app_ctx() -> flare_im_server_runtime::context::Ctx {
    Arc::new(Context::root().with_app_id("app-a"))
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
        Arc::new(GatewayPushPayloadCodec),
    )
}

pub(super) fn text_message(
    conversation_id: &str,
    server_id: &str,
    seq: u64,
    sender_id: &str,
) -> flare_im_core_protocol_grpc_types::common::Message {
    use flare_im_core_protocol_grpc_types::common::{
        MessageContent, TextContent, message_content::Content,
    };
    flare_im_core_protocol_grpc_types::common::Message {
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
    message: flare_im_core_protocol_grpc_types::common::Message,
) -> MessagePushRequest {
    MessagePushRequest {
        user_ids: recipients.iter().map(|user| user.to_string()).collect(),
        messages: vec![message],
        options: None,
    }
}

fn message_event_request(
    recipients: &[&str],
    message: flare_im_core_protocol_grpc_types::common::Message,
) -> EventPushRequest {
    EventPushRequest {
        user_ids: recipients.iter().map(|user| user.to_string()).collect(),
        conversation_id: message.conversation_id.clone(),
        max_conversation_seq: message.conversation_seq,
        delivery_mode: EventDeliveryMode::PingWithInline,
        inline_events_truncated: false,
        options: None,
        events: vec![flare_im_core_protocol_grpc_types::common::Event {
            conversation_id: message.conversation_id.clone(),
            conversation_seq: message.conversation_seq,
            r#type: EventType::EventMessage as i32,
            event_id: format!("evt-{}", message.server_id),
            payload: Some(
                flare_im_core_protocol_grpc_types::common::event::Payload::Message(message),
            ),
            ..Default::default()
        }],
    }
}

/// 已发布的离线任务，按 (用户, 设备) 排序。
pub(super) fn offline_tasks(publisher: &MockPushTaskPublisher) -> Vec<PushTask> {
    let mut tasks: Vec<PushTask> = publisher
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
            GatewayPushPayloadCodec
                .decode_message(task.push_payload.as_slice())
                .expect("online payload decodes")
                .user_ids
        })
        .collect()
}

/// 按设备判定在线、按设备发离线任务，以及提示事实与偏好的单元判定。
mod device_push_tests;
