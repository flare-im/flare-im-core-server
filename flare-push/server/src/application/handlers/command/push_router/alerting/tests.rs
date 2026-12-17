use flare_im_core_contracts::domain::push_task::{NotificationPreview, PushDisposition, PushTask};
use std::sync::atomic::AtomicUsize;

use flare_im_core_protocol::common::{
    ConversationType, Event, MessageRecallEvent, ReadReceiptEvent,
};
use flare_im_notify_rules::{
    Gate, GateConfig, Ladder, MultiDevicePolicy, PreviewMode, QuietHours, UserPrefs,
};
use flare_im_server_runtime::error::FlareError;

use super::super::tests::{
    MockConversationOnlineIndexReader, MockPushTaskPublisher, app_ctx, message_request,
    offline_tasks, text_message,
};
use super::*;
use crate::application::handlers::command::notify_gate::NotifyGate;
use crate::domain::aggregate::{AppNotifyPolicy, NotifyPolicy};
use crate::domain::ports::{
    BoundDevices, DeviceBindingRepository, NotifyPolicyRepository, NotifyPreference,
    UserNotifySettingsRepository,
};
use crate::infrastructure::adapters::MemoryGateStore;
use async_trait::async_trait;

const APP: &str = "app-a";

/// alice 只有一台手机（`alice-phone`）有推送绑定：iPhone，或者经个推登记的安卓机。
struct PhoneBindings {
    ios: bool,
}

#[async_trait]
impl DeviceBindingRepository for PhoneBindings {
    async fn bound_devices(
        &self,
        _ctx: &flare_im_server_runtime::context::Ctx,
        _app_id: &str,
        user_ids: &[String],
    ) -> std::result::Result<HashMap<String, BoundDevices>, FlareError> {
        Ok(user_ids
            .iter()
            .filter(|user_id| user_id.as_str() == "alice")
            .map(|user_id| (user_id.clone(), vec!["alice-phone".to_string()].into()))
            .collect())
    }

    async fn bound_devices_fresh(
        &self,
        _ctx: &flare_im_server_runtime::context::Ctx,
        _app_id: &str,
        user_id: &str,
    ) -> std::result::Result<BoundDevices, FlareError> {
        Ok(if user_id == "alice" {
            vec!["alice-phone".to_string()].into()
        } else {
            Vec::new().into()
        })
    }

    async fn device_profiles(
        &self,
        _ctx: &flare_im_server_runtime::context::Ctx,
        _app_id: &str,
        user_ids: &[String],
    ) -> std::result::Result<HashMap<String, Vec<DeviceProfile>>, FlareError> {
        Ok(user_ids
            .iter()
            .filter(|user_id| user_id.as_str() == "alice")
            .map(|user_id| {
                (
                    user_id.clone(),
                    vec![DeviceProfile {
                        device_id: "alice-phone".into(),
                        time_zone: "Asia/Shanghai".into(),
                        ios: self.ios,
                        vendor_badge: !self.ios,
                    }],
                )
            })
            .collect())
    }
}

/// alice 的手机已托管；`desktop` 为真时她的电脑在前台且正在看。
struct Reach {
    desktop: bool,
}

#[async_trait]
impl OnlineStatusReader for Reach {
    async fn device_reachability(
        &self,
        _ctx: &flare_im_server_runtime::context::Ctx,
        user_ids: &[String],
    ) -> Result<HashMap<String, UserReachability>> {
        let mut alice = UserReachability::offline();
        alice.record_session("alice-phone", true);
        if self.desktop {
            alice.record_session("alice-desktop", false);
            alice.record_attentive("alice-desktop");
        }
        Ok(user_ids
            .iter()
            .filter(|user_id| user_id.as_str() == "alice")
            .map(|user_id| (user_id.clone(), alice.clone()))
            .collect())
    }

    fn default_app_id(&self) -> &str {
        APP
    }
}

struct Settings(UserPrefs);

#[async_trait]
impl UserNotifySettingsRepository for Settings {
    async fn settings_for(
        &self,
        _ctx: &flare_im_server_runtime::context::Ctx,
        _app_id: &str,
        user_ids: &[String],
    ) -> std::result::Result<HashMap<String, UserPrefs>, FlareError> {
        Ok(user_ids
            .iter()
            .map(|user_id| (user_id.clone(), self.0))
            .collect())
    }
}

/// alice 对 `g-1` 的会话偏好（免打扰、仅 @我、归档）；群的波次没接线，只读这一项。
struct Prefs(NotifyPreference);

#[async_trait]
impl NotifyPolicyRepository for Prefs {
    async fn preferences_for(
        &self,
        _ctx: &flare_im_server_runtime::context::Ctx,
        _conversation_id: &str,
        user_ids: &[String],
    ) -> std::result::Result<HashMap<String, NotifyPreference>, FlareError> {
        Ok(user_ids
            .iter()
            .map(|user_id| (user_id.clone(), self.0))
            .collect())
    }

    async fn all_participants(
        &self,
        _ctx: &flare_im_server_runtime::context::Ctx,
        _conversation_id: &str,
        _cap: usize,
    ) -> std::result::Result<Option<HashMap<String, NotifyPreference>>, FlareError> {
        Ok(None)
    }

    async fn notification_subscribers(
        &self,
        _ctx: &flare_im_server_runtime::context::Ctx,
        _conversation_id: &str,
    ) -> std::result::Result<Vec<String>, FlareError> {
        Ok(Vec::new())
    }

    async fn participant_page(
        &self,
        _ctx: &flare_im_server_runtime::context::Ctx,
        _conversation_id: &str,
        _cursor: &str,
        _limit: usize,
    ) -> std::result::Result<crate::domain::ports::ParticipantPage, FlareError> {
        Ok(Default::default())
    }
}

struct Rig {
    router: PushRouterHandler,
    gate: Arc<NotifyGate>,
    publisher: Arc<MockPushTaskPublisher>,
}

fn rig(desktop: bool, prefs: UserPrefs, app: AppNotifyPolicy) -> Rig {
    rig_on(PhoneBindings { ios: true }, desktop, prefs, app)
}

fn rig_on(phone: PhoneBindings, desktop: bool, prefs: UserPrefs, app: AppNotifyPolicy) -> Rig {
    let publisher = Arc::new(MockPushTaskPublisher::default());
    let gate = Arc::new(NotifyGate::new(
        Arc::new(MemoryGateStore::primary()),
        Arc::new(MemoryGateStore::fallback()),
        Arc::new(NotifyPolicy::new(HashMap::from([(APP.to_string(), app)]))),
    ));
    let router = PushRouterHandler::new(
        Arc::new(Reach { desktop }),
        Arc::new(MockConversationOnlineIndexReader {
            user_ids: Vec::new(),
            calls: Arc::new(AtomicUsize::new(0)),
        }),
        Arc::new(phone),
        publisher.clone(),
        Arc::new(GatewayPushPayloadCodec),
    )
    .with_settings(Arc::new(Settings(prefs)))
    .with_notify_gate(gate.clone());
    Rig {
        router,
        gate,
        publisher,
    }
}

fn group_message(server_id: &str, seq: u64) -> flare_im_core_protocol::common::Message {
    let mut message = text_message("g-1", server_id, seq, "bob");
    message.conversation_type = ConversationType::Group as i32;
    message
}

impl Rig {
    async fn send(&self, server_id: &str, seq: u64) {
        self.router
            .handle_message(
                &app_ctx(),
                message_request(&["alice"], group_message(server_id, seq)),
            )
            .await
            .expect("handle_message");
    }

    async fn event(&self, event: Event) {
        self.router
            .handle_event(
                &app_ctx(),
                EventPushRequest {
                    user_ids: vec!["bob".to_string()],
                    conversation_id: "g-1".to_string(),
                    events: vec![event],
                    ..Default::default()
                },
            )
            .await
            .expect("handle_event");
    }

    /// 把到期队列里的全部条目当作已到期处理。
    async fn run_due(&self) -> usize {
        let entries = self.gate.claim_due(i64::MAX, 100).await;
        let claimed = entries.len();
        for entry in entries {
            self.router
                .handle_notify_due(&app_ctx(), entry)
                .await
                .expect("due entry");
        }
        claimed
    }

    fn tasks(&self) -> Vec<PushTask> {
        offline_tasks(&self.publisher)
    }
}

fn read_receipt(reader: &str, read_seq: u64) -> Event {
    Event {
        conversation_id: "g-1".to_string(),
        r#type: EventType::EventReadReceipt as i32,
        event_id: "evt-read".to_string(),
        payload: Some(event::Payload::Read(ReadReceiptEvent {
            conversation_id: "g-1".to_string(),
            read_seq,
            user_id: reader.to_string(),
            ..Default::default()
        })),
        ..Default::default()
    }
}

fn recall(server_id: &str) -> Event {
    Event {
        conversation_id: "g-1".to_string(),
        r#type: EventType::EventMessageRecall as i32,
        event_id: "evt-recall".to_string(),
        payload: Some(event::Payload::Recall(MessageRecallEvent {
            server_msg_id: server_id.to_string(),
            ..Default::default()
        })),
        ..Default::default()
    }
}

fn disposition(task: &PushTask) -> PushDisposition {
    task.disposition
}

#[tokio::test]
async fn sound_and_vibration_reach_the_device_task_independently() {
    for (sound, vibration) in [(true, false), (false, true), (false, false)] {
        let prefs = UserPrefs {
            sound,
            vibration,
            ..Default::default()
        };
        for gated in [false, true] {
            let mut rig = rig(false, prefs, AppNotifyPolicy::default());
            if !gated {
                rig.router.notify_gate = None;
            }
            rig.send("m-1", 1).await;
            let tasks = rig.tasks();
            assert_eq!(tasks.len(), 1);
            assert_eq!(disposition(&tasks[0]), PushDisposition::Loud);
            assert_eq!(tasks[0].sound, Some(sound));
            assert_eq!(tasks[0].vibration, Some(vibration));
        }
    }
}

/// 同一个群接连两条：第一条响铃，第二条被合并，间隔结束补一次静默的尾部刷新，条数是 2。
/// iOS 设备的任务带角标绝对值。
#[tokio::test]
async fn a_burst_rings_once_then_ends_with_a_quiet_tail() {
    let rig = rig(false, UserPrefs::default(), AppNotifyPolicy::default());
    rig.send("m-1", 1).await;
    rig.send("m-2", 2).await;

    let tasks = rig.tasks();
    assert_eq!(tasks.len(), 1, "第二条被合并，不立即推送");
    assert_eq!(disposition(&tasks[0]), PushDisposition::Loud);
    assert_eq!(tasks[0].count, 1);
    assert_eq!(tasks[0].badge, Some(1));
    assert_eq!(tasks[0].preview, NotificationPreview::Full);

    assert_eq!(rig.run_due().await, 1);
    let tasks = rig.tasks();
    assert_eq!(tasks.len(), 2);
    let tail = tasks
        .iter()
        .find(|task| disposition(task) == PushDisposition::Quiet)
        .expect("tail refresh");
    assert_eq!(tail.count, 2);
    assert_eq!(tail.conversation_seq, 2);
    assert_eq!(tail.message_id, "m-2");
    assert_eq!(tail.badge, Some(2));
    assert_eq!(tail.collapse_key, tasks[0].collapse_key);
}

/// 收件箱的通知互不相干：每条各占一个槽位和合并键，谁也不替换谁。接连两条时第二条按设备间隔
/// 静默出现（与两个不同会话一样），但仍是单独的一条，条数各为 1。
#[tokio::test]
async fn inbox_notices_each_ring_under_their_own_collapse_key() {
    use flare_im_core_contracts::constants::user_inbox::user_inbox_conversation_id;
    use flare_im_core_protocol::common::{
        MessageContent, NotificationContent, message_content::Content,
    };

    let rig = rig(false, UserPrefs::default(), AppNotifyPolicy::default());
    let inbox = user_inbox_conversation_id("alice");
    for id in ["n-1", "n-2"] {
        let message = flare_im_core_protocol::common::Message {
            conversation_id: inbox.clone(),
            server_id: id.to_string(),
            sender_id: "integration".to_string(),
            content: Some(MessageContent {
                content: Some(Content::Notification(NotificationContent {
                    title: "新申请".into(),
                    play_sound: true,
                    show_badge: true,
                    ..Default::default()
                })),
            }),
            ..Default::default()
        };
        rig.router
            .handle_message(&app_ctx(), message_request(&["alice"], message))
            .await
            .expect("handle_message");
    }
    let tasks = rig.tasks();
    assert_eq!(tasks.len(), 2, "{tasks:?}");
    let shapes: Vec<_> = tasks
        .iter()
        .map(|task| (task.disposition, task.count))
        .collect();
    assert_eq!(
        shapes,
        [(PushDisposition::Loud, 1), (PushDisposition::Quiet, 1)]
    );
    for (task, id) in tasks.iter().zip(["n-1", "n-2"]) {
        assert_eq!(task.message_id, id);
        assert_eq!(
            task.collapse_key,
            conversation_collapse_key(APP, &format!("{inbox}#{id}"))
        );
    }
    assert_eq!(rig.run_due().await, 0, "各占一个槽位，没有尾部刷新");
}

/// 群里的普通提示与尾部刷新走群通道，已读之后的清除走单聊通道。
#[tokio::test]
async fn group_alerts_tails_and_corrections_take_their_lanes() {
    let rig = rig(false, UserPrefs::default(), AppNotifyPolicy::default());
    rig.send("m-1", 1).await;
    rig.send("m-2", 2).await;
    assert_eq!(rig.run_due().await, 1);
    rig.event(read_receipt("alice", 2)).await;
    let lanes: Vec<(PushDisposition, OfflineLane)> = rig
        .publisher
        .offline_with_lanes()
        .iter()
        .map(|(task, lane)| (disposition(task), *lane))
        .collect();
    assert_eq!(
        lanes,
        vec![
            (PushDisposition::Loud, OfflineLane::Group),
            (PushDisposition::Quiet, OfflineLane::Group),
            (PushDisposition::Clear, OfflineLane::Direct),
        ]
    );
}

/// 用户在电脑上正看着：手机的提示推迟；推迟期间在电脑上读了，就不再推。
#[tokio::test]
async fn a_read_on_the_desktop_cancels_the_delayed_phone_alert() {
    let rig = rig(true, UserPrefs::default(), AppNotifyPolicy::default());
    rig.send("m-1", 1).await;
    assert!(rig.tasks().is_empty(), "别的设备在看，手机先不响");

    rig.event(read_receipt("alice", 1)).await;
    assert_eq!(rig.run_due().await, 0, "推迟登记已随已读取消");
    assert!(
        rig.tasks()
            .iter()
            .all(|task| disposition(task) != PushDisposition::Loud)
    );
}

/// 推迟期间没人读：到期后照常进闸门，响铃。
#[tokio::test]
async fn an_unread_delayed_alert_rings_when_due() {
    let prefs = UserPrefs {
        vibration: false,
        ..Default::default()
    };
    let rig = rig(true, prefs, AppNotifyPolicy::default());
    rig.send("m-1", 1).await;
    rig.send("m-2", 2).await;
    assert!(rig.tasks().is_empty());

    assert_eq!(rig.run_due().await, 1, "同一会话只有一条推迟登记");
    let tasks = rig.tasks();
    let loud: Vec<_> = tasks
        .iter()
        .filter(|task| disposition(task) == PushDisposition::Loud)
        .collect();
    assert_eq!(loud.len(), 1);
    assert_eq!(loud[0].count, 2, "推迟期间来的两条一起算");
    assert_eq!(loud[0].message_id, "m-2");
    assert_eq!(loud[0].sound, Some(true));
    assert_eq!(loud[0].vibration, Some(false));
}

/// 多端「只更新角标」：别的设备在看时，iOS 手机只收到角标。
#[tokio::test]
async fn badge_only_policy_sends_just_the_badge() {
    let prefs = UserPrefs {
        multi_device: MultiDevicePolicy::BadgeOnly,
        ..UserPrefs::default()
    };
    let rig = rig(true, prefs, AppNotifyPolicy::default());
    rig.send("m-1", 1).await;
    let tasks = rig.tasks();
    assert_eq!(tasks.len(), 1);
    assert_eq!(disposition(&tasks[0]), PushDisposition::BadgeOnly);
    assert_eq!(tasks[0].badge, Some(1));
    assert!(tasks[0].collapse_key.is_empty(), "只改角标，不替换通知");
}

/// 会话在别的设备上被读：确实推过的这台设备收到清除，角标减去这个会话的贡献。
#[tokio::test]
async fn a_read_elsewhere_clears_the_notification_and_the_badge() {
    let rig = rig(false, UserPrefs::default(), AppNotifyPolicy::default());
    rig.send("m-1", 1).await;
    rig.event(read_receipt("alice", 1)).await;

    let tasks = rig.tasks();
    let clear = tasks
        .iter()
        .find(|task| disposition(task) == PushDisposition::Clear)
        .expect("clear correction");
    assert_eq!(clear.device_id, "alice-phone");
    assert_eq!(clear.badge, Some(0));
    assert_eq!(clear.collapse_key, tasks[0].collapse_key);

    // 同一个已读再来一遍（重投、分批）：没有第二条清除。
    rig.event(read_receipt("alice", 1)).await;
    assert_eq!(
        rig.tasks()
            .iter()
            .filter(|task| disposition(task) == PushDisposition::Clear)
            .count(),
        1
    );
    // 别人读了不关 alice 的通知。
    rig.event(read_receipt("bob", 1)).await;
    assert_eq!(rig.tasks().len(), 2);
}

/// 经个推登记的安卓机：提醒带角标绝对值（个推据此设华为、荣耀的桌面角标），已读时角标表照样减；
/// 安卓没有只改角标的推送，清除不带数。
#[tokio::test]
async fn a_getui_android_phone_gets_the_badge_on_alerts_only() {
    let rig = rig_on(
        PhoneBindings { ios: false },
        false,
        UserPrefs::default(),
        AppNotifyPolicy::default(),
    );
    rig.send("m-1", 1).await;
    assert_eq!(rig.tasks()[0].badge, Some(1));

    rig.event(read_receipt("alice", 1)).await;
    let tasks = rig.tasks();
    let clear = tasks
        .iter()
        .find(|task| disposition(task) == PushDisposition::Clear)
        .expect("clear correction");
    assert_eq!(clear.badge, None);
    assert!(
        tasks
            .iter()
            .all(|task| disposition(task) != PushDisposition::BadgeOnly)
    );

    // 读掉的那条不再算：下一条的数从 1 开始。
    rig.send("m-2", 2).await;
    let tasks = rig.tasks();
    let next = tasks.last().expect("next alert");
    assert_ne!(disposition(next), PushDisposition::Clear);
    assert_eq!(next.badge, Some(1));
}

/// 撤回的正是设备上展示的那条：用撤回文案替换，条数减一；不是展示的那条不修正。
#[tokio::test]
async fn recalling_the_shown_message_replaces_the_notification() {
    let rig = rig(false, UserPrefs::default(), AppNotifyPolicy::default());
    rig.send("m-1", 1).await;
    rig.event(recall("m-0")).await;
    assert_eq!(rig.tasks().len(), 1, "没展示过的消息被撤回不用修正");

    rig.event(recall("m-1")).await;
    let tasks = rig.tasks();
    let replaced = tasks
        .iter()
        .find(|task| disposition(task) == PushDisposition::RecallReplace)
        .expect("recall replace");
    assert_eq!(replaced.count, 0);
    assert_eq!(replaced.badge, Some(0));
    assert_eq!(replaced.collapse_key, tasks[0].collapse_key);
}

/// 预览取用户设置与应用强制隐藏中更严的；勿扰时段里普通消息静默送达。
#[tokio::test]
async fn preview_and_quiet_hours_shape_the_task() {
    let prefs = UserPrefs {
        preview: PreviewMode::SenderOnly,
        // 全天勿扰。
        quiet_hours: Some(QuietHours {
            start_minute: 0,
            end_minute: 0,
            weekdays: QuietHours::EVERY_DAY,
            allow_mentions: false,
        }),
        ..UserPrefs::default()
    };
    let strict = AppNotifyPolicy {
        force_hidden_preview: true,
        ..AppNotifyPolicy::default()
    };
    let rig = rig(false, prefs, strict);
    rig.send("m-1", 1).await;
    let tasks = rig.tasks();
    assert_eq!(tasks.len(), 1);
    assert_eq!(disposition(&tasks[0]), PushDisposition::Quiet);
    assert_eq!(tasks[0].preview, NotificationPreview::Hidden);
}

/// 摘要模式：一分钟内六个会话都来了消息，从第六个起各会话只静默更新，另有一条设备级的摘要。
#[tokio::test]
async fn many_conversations_at_once_enter_digest_mode() {
    // 摘要间隔调到最短，这一轮里就能看到摘要响铃。
    let config = GateConfig {
        digest_ladder: Ladder::new(&[1]).unwrap(),
        device_min_loud_gap_ms: 0,
        ..GateConfig::default()
    };
    let app = AppNotifyPolicy {
        gate: Gate::new(config),
        ..AppNotifyPolicy::default()
    };
    let rig = rig(false, UserPrefs::default(), app);
    for index in 0..8u64 {
        let mut message = text_message(&format!("g-{index}"), &format!("m-{index}"), 1, "bob");
        message.conversation_type = ConversationType::Group as i32;
        rig.router
            .handle_message(&app_ctx(), message_request(&["alice"], message))
            .await
            .expect("handle_message");
        // 摘要要求距进入摘要模式至少一个间隔（1 毫秒）。
        tokio::time::sleep(std::time::Duration::from_millis(3)).await;
    }
    let tasks = rig.tasks();
    let digest: Vec<_> = tasks
        .iter()
        .filter(|task| disposition(task) == PushDisposition::Digest)
        .collect();
    assert!(!digest.is_empty(), "摘要通知要响");
    let digest_key = device_digest_collapse_key(APP, "alice", "alice-phone");
    assert!(digest.iter().all(|task| task.collapse_key == digest_key));
    assert!(digest.iter().all(|task| task.digest_conversations >= 1));
    assert!(digest.iter().all(|task| task.conversation_id.is_empty()));
}

#[test]
fn event_corrections_collect_reads_and_recalls() {
    let request = EventPushRequest {
        conversation_id: "g-1".to_string(),
        events: vec![
            read_receipt("alice", 3),
            read_receipt("alice", 5),
            read_receipt("", 9),
            recall("m-1"),
            recall("m-1"),
            Event {
                r#type: EventType::EventMessage as i32,
                ..Default::default()
            },
        ],
        ..Default::default()
    };
    let corrections = EventCorrections::of(&request);
    assert_eq!(
        corrections.reads,
        HashMap::from([(("g-1".to_string(), "alice".to_string()), 5)])
    );
    assert_eq!(
        corrections.recalls,
        vec![("g-1".to_string(), "m-1".to_string())]
    );
    assert!(EventCorrections::of(&EventPushRequest::default()).is_empty());
}

/// r19（X2）：系统消息声明不响、不计角标（I4），闸门照办：不推送，也不计进角标，之后的普通消息
/// 角标从 1 起；只关声音的系统消息静默更新，照样计角标。
#[tokio::test]
async fn a_system_message_that_declines_sound_and_badge_neither_rings_nor_counts() {
    use flare_im_core_protocol::common::{MessageContent, SystemContent, message_content::Content};

    async fn send_system(rig: &Rig, play_sound: Option<bool>, show_badge: Option<bool>) {
        let mut message = group_message("m-1", 1);
        message.content = Some(MessageContent {
            content: Some(Content::System(SystemContent {
                event_kind: "x.y".into(),
                body: "notice".into(),
                play_sound,
                show_badge,
                ..Default::default()
            })),
        });
        rig.router
            .handle_message(&app_ctx(), message_request(&["alice"], message))
            .await
            .expect("handle_message");
    }

    let declined = rig(false, UserPrefs::default(), AppNotifyPolicy::default());
    send_system(&declined, Some(false), Some(false)).await;
    assert!(
        declined.tasks().is_empty(),
        "X2: a system message that declines sound and badge still reached the device"
    );
    declined.send("m-2", 2).await;
    let tasks = declined.tasks();
    assert_eq!(tasks.len(), 1);
    assert_eq!(disposition(&tasks[0]), PushDisposition::Loud);
    assert_eq!(
        tasks[0].badge,
        Some(1),
        "X2: the declined system message counted toward the badge"
    );

    let quiet = rig(false, UserPrefs::default(), AppNotifyPolicy::default());
    send_system(&quiet, Some(false), None).await;
    let tasks = quiet.tasks();
    assert_eq!(tasks.len(), 1);
    assert_eq!(disposition(&tasks[0]), PushDisposition::Quiet);
    assert_eq!(tasks[0].badge, Some(1));
}

/// r20（X7）：角标单一公式（I6）。闸门给 iPhone 推的角标回放规则 crate 的角标向量
/// （`flare-im-notify-rules/tests/vectors/badge.json`），与引擎未读总数回放同一份、得到同样的值。
/// 归档、免打扰、仅 @我 经会话偏好替身给进来。
///
/// 带 `group_members` 的超大群用例不在这里回放：闸门不知道成员数与「全部消息通知」，超大群的
/// 口径由群波次只枚举订阅者、点名的人另行直接推来落实（见 `waves`），这里走的是按收件人推送。
#[tokio::test]
async fn the_server_badge_follows_the_shared_badge_vectors() {
    use flare_im_core_protocol::common::{
        Mention, MentionType, MessageContent, TextContent, message_content::Content,
    };

    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../../flare-im-notify-rules/tests/vectors/badge.json");
    let text = std::fs::read_to_string(&path)
        .unwrap_or_else(|error| panic!("read {}: {error}", path.display()));
    let vectors: serde_json::Value = serde_json::from_str(&text).expect("badge vectors");
    assert_eq!(vectors["format"], 1);
    let mut mismatches = Vec::new();
    let mut replayed = 0;
    for case in vectors["cases"].as_array().expect("cases") {
        let input = &case["input"];
        if input.get("group_members").is_some() {
            eprintln!(
                "skipped {}: the gate has no member count or notify-all; large groups are settled by the group wave audience",
                case["name"]
            );
            continue;
        }
        replayed += 1;
        let flag = |key: &str| input[key].as_bool().expect(key);
        let count = |key: &str| input[key].as_u64().expect(key);
        let Rig {
            router,
            gate,
            publisher,
        } = rig(false, UserPrefs::default(), AppNotifyPolicy::default());
        let rig = Rig {
            router: router.with_notify_policy(Arc::new(Prefs(NotifyPreference {
                muted: flag("muted"),
                mention_only: flag("mention_only"),
                archived: flag("archived"),
            }))),
            gate,
            publisher,
        };
        let mentions = count("mentions");
        for seq in 1..=count("unread") {
            let mut message = group_message(&format!("m-{seq}"), seq);
            if seq <= mentions {
                message.content = Some(MessageContent {
                    content: Some(Content::Text(TextContent {
                        text: "@alice".to_string(),
                        mentions: vec![Mention {
                            r#type: MentionType::User as i32,
                            user_id: "alice".to_string(),
                            ..Default::default()
                        }],
                    })),
                });
            }
            rig.router
                .handle_message(&app_ctx(), message_request(&["alice"], message))
                .await
                .expect("handle_message");
        }
        for _ in 0..8 {
            if rig.run_due().await == 0 {
                break;
            }
        }
        let badge = rig
            .tasks()
            .iter()
            .filter_map(|task| task.badge)
            .max()
            .unwrap_or(0);
        let expected = case["expect"]["weight"].as_u64().expect("weight");
        if u64::from(badge) != expected {
            mismatches.push(format!(
                "{}: server {badge}, formula {expected}",
                case["name"].as_str().unwrap_or_default()
            ));
        }
    }
    assert!(replayed >= 8, "only {replayed} badge vectors replayed");
    assert!(
        mismatches.is_empty(),
        "X7: the server gate badge disagrees with the shared badge vectors: {mismatches:?}"
    );
}
