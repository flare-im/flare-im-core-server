use super::testing::{WatchFixture, detached, device, fixture};
use super::*;
use crate::domain::aggregate::Attention;
use flare_im_core_contracts::domain::device_handoff::{DeviceHandoff, DeviceHandoffCause};
use flare_im_core_protocol::common::message_content::Content;
use flare_im_core_protocol::common::{EventType, MessageContent, NotificationContent};

const PARKING: DeviceLinkState = DeviceLinkState {
    app_state: AppState::Parking,
    attention: Attention::Unspecified,
};
const STANDBY: DeviceLinkState = DeviceLinkState {
    app_state: AppState::Standby,
    attention: Attention::Unspecified,
};
const DEFERRED: DeviceLinkState = DeviceLinkState {
    app_state: AppState::Deferred,
    attention: Attention::Unspecified,
};

fn ms(millis: u64) -> Duration {
    Duration::from_millis(millis)
}

fn item(conversation_id: &str, seq: u64) -> DeliveryItem {
    DeliveryItem::new(conversation_id, seq, &format!("m-{seq}"))
}

fn ack(conversation_id: &str, last_delivered_seq: u64) -> DeliveryAck {
    DeliveryAck {
        conversation_id: conversation_id.to_string(),
        last_delivered_seq,
        ..Default::default()
    }
}

fn pending_of(handoff: &DeviceHandoff) -> Vec<(String, u64)> {
    handoff
        .pending
        .iter()
        .map(|item| (item.conversation_id.clone(), item.seq))
        .collect()
}

/// 登记一条前台连接并写一帧可提示的消息，返回写出时刻。
fn written(f: &WatchFixture, connection_id: &str, items: &[DeliveryItem]) -> Instant {
    f.watch
        .register(connection_id, device("u1"), DeviceLinkState::FOREGROUND);
    let at = Instant::now();
    let mut targets = vec![connection_id.to_string()];
    f.watch.admit_at(&mut targets, items, at);
    assert_eq!(targets, [connection_id], "a live connection is written to");
    at
}

#[test]
fn an_ack_clears_that_conversation_up_to_the_acked_seq() {
    let f = fixture(DeliveryWatchConfig::default());
    written(&f, "c1", &[item("g1", 5), item("g1", 6), item("g2", 9)]);
    f.watch
        .register("c2", device("u2"), DeviceLinkState::FOREGROUND);
    let mut targets = vec!["c2".to_string()];
    f.watch
        .admit_at(&mut targets, &[item("g1", 5)], Instant::now());

    f.watch.confirm("c1", &ack("g1", 5));
    assert_eq!(f.watch.pending("c1"), [item("g1", 6), item("g2", 9)]);
    // 只清发确认的那条连接。
    assert_eq!(f.watch.pending("c2"), [item("g1", 5)]);

    // 逐条点到消息 ID 的确认也算数。
    f.watch.confirm(
        "c1",
        &DeliveryAck {
            conversation_id: "g2".to_string(),
            server_msg_ids: vec!["m-9".to_string()],
            ..Default::default()
        },
    );
    assert_eq!(f.watch.pending("c1"), [item("g1", 6)]);

    f.watch.confirm("c1", &ack("g1", 100));
    assert!(f.watch.pending("c1").is_empty());
    // 没在跟踪的连接发来确认：忽略。
    f.watch.confirm("ghost", &ack("g1", 100));
    assert!(f.handoffs.take().is_empty());
}

#[tokio::test]
async fn an_unconfirmed_alert_is_handed_off_probed_and_the_dead_link_closed() {
    let f = fixture(DeliveryWatchConfig::default());
    let t0 = written(&f, "c1", &[item("g1", 5), item("g2", 7)]);

    // 前台期限 3s 之内不动作。
    assert!(f.watch.sweep(t0 + ms(2_900)).await.is_empty());
    assert!(f.handoffs.take().is_empty());

    let actions = f.watch.sweep(t0 + ms(3_000)).await;
    assert_eq!(actions, [LinkAction::Ping(Arc::from("c1"))]);
    let handoffs = f.handoffs.take();
    assert_eq!(handoffs.len(), 1);
    let handoff = &handoffs[0];
    assert_eq!(handoff.cause, DeviceHandoffCause::AckTimeout);
    assert_eq!(handoff.app_id, "t1");
    assert_eq!(handoff.user_id, "u1");
    assert_eq!(handoff.device_id, "dev-u1");
    assert_eq!(handoff.connection_id, "c1");
    assert_eq!(handoff.gateway_id, "gateway-test");
    assert!(handoff.occurred_at > 0);
    assert_eq!(
        pending_of(handoff),
        [("g1".to_string(), 5), ("g2".to_string(), 7)]
    );
    assert_eq!(handoff.pending[0].message_id, "m-5");
    assert!(
        f.watch.pending("c1").is_empty(),
        "handed-off entries leave the ring"
    );
    assert_eq!(f.metrics.delivery_ack_timeouts_total.get(), 1);
    assert_eq!(f.handoffs_counted("ack_timeout"), 1);
    assert_eq!(f.metrics.connections_immediate_handoff.get(), 1);

    // 探活期限 5s 内没有 PONG 也没有确认：关闭，且只关一次。
    assert!(f.watch.sweep(t0 + ms(7_900)).await.is_empty());
    assert_eq!(
        f.watch.sweep(t0 + ms(8_000)).await,
        [LinkAction::Close(Arc::from("c1"))]
    );
    assert!(f.watch.sweep(t0 + ms(60_000)).await.is_empty());
    assert_eq!(f.watch.timer_count(), 0);
    assert!(f.handoffs.take().is_empty());
    assert_eq!(f.metrics.connections_probe_closed_total.get(), 1);

    // 关闭带来的断开把这条连接的状态清掉，立即交接的计数随之归零。
    f.watch.unregister("c1").await;
    assert_eq!(f.metrics.connections_immediate_handoff.get(), 0);
}

/// PONG 只取消待关闭：连接保留，但它仍然没在确认送达，可提示的帧继续当场交接；
/// 回了送达确认才回到正常跟踪。
#[tokio::test]
async fn a_pong_keeps_the_connection_but_its_alerts_keep_going_to_push_until_an_ack() {
    let f = fixture(DeliveryWatchConfig::default());
    let t0 = written(&f, "c1", &[item("g1", 5)]);
    assert_eq!(f.watch.sweep(t0 + ms(3_000)).await.len(), 1);
    f.handoffs.take();

    // PONG 在探活发出 1s 后到达：不再关连接，往返时延记进质量服务。
    f.watch.on_pong_at("c1", t0 + ms(4_000)).await;
    assert_eq!(f.quality.rtt("c1").await, Some(ms(1_000)));
    assert!(
        f.watch.sweep(t0 + ms(8_000)).await.is_empty(),
        "a PONG cancels the pending close"
    );
    assert_eq!(f.metrics.connections_probe_closed_total.get(), 0);
    assert_eq!(f.metrics.connections_immediate_handoff.get(), 1);

    // 仍在立即交接：帧照写，可提示的内容不等期限、当场交接、不入环；不提示的帧不受影响。
    let mut targets = vec!["c1".to_string()];
    f.watch
        .admit_at(&mut targets, &[item("g1", 6)], t0 + ms(9_000));
    assert_eq!(targets, ["c1"]);
    f.watch.admit_at(&mut targets, &[], t0 + ms(9_100));
    assert_eq!(targets, ["c1"]);
    let handoffs = f.handoffs.take();
    assert_eq!(handoffs.len(), 1);
    assert_eq!(handoffs[0].cause, DeviceHandoffCause::AckTimeout);
    assert_eq!(pending_of(&handoffs[0]), [("g1".to_string(), 6)]);
    assert!(f.watch.pending("c1").is_empty());
    // 没有在等确认的条目，也就不会再超时、再探活。
    assert!(f.watch.sweep(t0 + ms(60_000)).await.is_empty());
    assert_eq!(f.metrics.delivery_ack_timeouts_total.get(), 1);
    assert_eq!(f.handoffs_counted("ack_timeout"), 2);

    // 回了送达确认：恢复入环等确认。
    f.watch.confirm("c1", &ack("g1", 6));
    assert_eq!(f.metrics.connections_immediate_handoff.get(), 0);
    f.watch
        .admit_at(&mut targets, &[item("g1", 7)], t0 + ms(61_000));
    assert_eq!(f.watch.pending("c1"), [item("g1", 7)]);
    assert!(f.handoffs.take().is_empty());

    // 不在探活中的 PONG 不产生样本，也不出错。
    f.watch.on_pong_at("ghost", t0 + ms(61_000)).await;
    assert_eq!(f.quality.rtt("ghost").await, None);
}

#[tokio::test]
async fn any_delivery_ack_cancels_the_close_and_ends_immediate_handoff() {
    let f = fixture(DeliveryWatchConfig::default());
    let t0 = written(&f, "c1", &[item("g1", 5)]);
    assert_eq!(f.watch.sweep(t0 + ms(3_000)).await.len(), 1);
    f.handoffs.take();

    // 确认的是别的会话也算：对端在处理下行，也在负责提示。
    f.watch.confirm("c1", &ack("another", 1));
    assert_eq!(f.metrics.connections_immediate_handoff.get(), 0);
    assert!(f.watch.sweep(t0 + ms(8_000)).await.is_empty());
    let mut targets = vec!["c1".to_string()];
    f.watch
        .admit_at(&mut targets, &[item("g1", 6)], t0 + ms(8_100));
    assert_eq!(f.watch.pending("c1"), [item("g1", 6)]);
    assert!(f.handoffs.take().is_empty());
}

/// 任何一次设备状态上报都证明进程还活着，取消待关闭；只有报告回到前台才结束立即交接。
#[tokio::test]
async fn a_device_state_report_cancels_the_close_and_only_active_ends_immediate_handoff() {
    let f = fixture(DeliveryWatchConfig::default());
    let t0 = written(&f, "c1", &[item("g1", 5)]);
    assert!(f.watch.set_device_state("c1", STANDBY));
    assert_eq!(
        f.watch.sweep(t0 + ms(1_500)).await,
        [LinkAction::Ping(Arc::from("c1"))]
    );
    f.handoffs.take();

    // 仍报后台：进程活着，不再关连接；但它没在提示用户，可提示的帧继续当场交接。
    assert!(f.watch.set_device_state("c1", STANDBY));
    assert!(
        f.watch.sweep(t0 + ms(6_500)).await.is_empty(),
        "a device state report cancels the pending close"
    );
    assert_eq!(f.metrics.connections_probe_closed_total.get(), 0);
    assert_eq!(f.metrics.connections_immediate_handoff.get(), 1);
    let mut targets = vec!["c1".to_string()];
    f.watch
        .admit_at(&mut targets, &[item("g1", 6)], t0 + ms(7_000));
    assert_eq!(targets, ["c1"]);
    assert_eq!(f.handoffs.take().len(), 1);
    assert!(f.watch.pending("c1").is_empty());

    // 报告回到前台：恢复入环等确认。
    assert!(f.watch.set_device_state("c1", DeviceLinkState::FOREGROUND));
    assert_eq!(f.metrics.connections_immediate_handoff.get(), 0);
    f.watch
        .admit_at(&mut targets, &[item("g1", 7)], t0 + ms(7_100));
    assert_eq!(f.watch.pending("c1"), [item("g1", 7)]);
    assert!(f.handoffs.take().is_empty());
}

/// 报告回到前台时待关闭还在：立即交接结束、待关闭取消，一步到位回到正常跟踪。
#[tokio::test]
async fn reporting_the_foreground_during_a_probe_returns_to_normal_tracking() {
    let f = fixture(DeliveryWatchConfig::default());
    let t0 = written(&f, "c1", &[item("g1", 5)]);
    assert_eq!(f.watch.sweep(t0 + ms(3_000)).await.len(), 1);
    f.handoffs.take();

    assert!(f.watch.set_device_state("c1", DeviceLinkState::FOREGROUND));
    let mut targets = vec!["c1".to_string()];
    f.watch
        .admit_at(&mut targets, &[item("g1", 6)], t0 + ms(4_000));
    assert_eq!(f.watch.pending("c1"), [item("g1", 6)]);

    // 原先的探活期限（t0 + 8s）作废；新条目按前台期限 3s 在 t0 + 7s 超时。
    assert!(f.watch.sweep(t0 + ms(6_900)).await.is_empty());
    assert_eq!(
        f.watch.sweep(t0 + ms(7_000)).await,
        [LinkAction::Ping(Arc::from("c1"))]
    );
    assert_eq!(f.metrics.connections_probe_closed_total.get(), 0);
    assert_eq!(f.metrics.delivery_ack_timeouts_total.get(), 2);
}

/// 声明了 `Deferred` 的连接每一帧都照常收，但完全不跟踪：不入环、没有期限、不交接、
/// 不探活；断开时也没有可交接的。
#[tokio::test]
async fn a_deferred_connection_receives_every_frame_and_is_never_watched() {
    let f = fixture(DeliveryWatchConfig::default());
    f.watch.register("c1", device("u1"), DEFERRED);
    let t0 = Instant::now();
    let mut targets = vec!["c1".to_string()];
    f.watch.admit_at(&mut targets, &[item("g1", 5)], t0);
    assert_eq!(targets, ["c1"]);
    f.watch.admit_at(&mut targets, &[], t0);
    assert_eq!(targets, ["c1"]);
    assert!(f.watch.pending("c1").is_empty());
    assert_eq!(f.watch.timer_count(), 0);

    assert!(f.watch.sweep(t0 + ms(60_000)).await.is_empty());
    f.watch.unregister("c1").await;
    assert!(f.handoffs.take().is_empty());
    assert_eq!(f.metrics.delivery_ack_timeouts_total.get(), 0);
    assert_eq!(f.metrics.connections_immediate_handoff.get(), 0);
    for cause in ["parked", "ack_timeout", "link_lost"] {
        assert_eq!(f.handoffs_counted(cause), 0, "{cause}");
    }
}

/// 前台 → `Deferred`：声明之前写出、还没确认的条目，路由没有为它们推送过，声明的那一刻
/// 立刻按 `Parked` 交接（是设备自己把提示交给推送，不是确认超时）；此后写出的帧不再跟踪。
/// 重复声明、断开都不会再交接。
#[tokio::test]
async fn declaring_deferred_hands_off_what_was_written_before_and_stops_watching() {
    let f = fixture(DeliveryWatchConfig::default());
    let t0 = written(&f, "c1", &[item("g1", 5), item("g2", 7)]);

    assert!(f.watch.set_device_state("c1", DEFERRED));
    let handoffs = f.handoffs.take();
    assert_eq!(handoffs.len(), 1);
    assert_eq!(handoffs[0].cause, DeviceHandoffCause::Parked);
    assert_eq!(handoffs[0].connection_id, "c1");
    assert_eq!(
        pending_of(&handoffs[0]),
        [("g1".to_string(), 5), ("g2".to_string(), 7)]
    );
    assert!(f.watch.pending("c1").is_empty());
    assert_eq!(f.handoffs_counted("parked"), 1);
    assert_eq!(f.handoffs_counted("ack_timeout"), 0);

    // 声明之后写出的帧：照写，不入环，不交接。
    let mut targets = vec!["c1".to_string()];
    f.watch
        .admit_at(&mut targets, &[item("g1", 8)], t0 + ms(500));
    assert_eq!(targets, ["c1"]);
    assert!(f.watch.pending("c1").is_empty());
    // 声明之前排下的期限到点时环已清空：不算超时，不探活。
    assert!(f.watch.sweep(t0 + ms(60_000)).await.is_empty());
    assert_eq!(f.metrics.delivery_ack_timeouts_total.get(), 0);

    assert!(f.watch.set_device_state("c1", DEFERRED));
    f.watch.unregister("c1").await;
    assert!(f.handoffs.take().is_empty());
}

/// 声明 `Deferred` 时正在待关闭、立即交接：两者都结束，之后的可提示帧不再当场交接。
#[tokio::test]
async fn declaring_deferred_cancels_the_close_and_ends_immediate_handoff() {
    let f = fixture(DeliveryWatchConfig::default());
    let t0 = written(&f, "c1", &[item("g1", 5)]);
    assert!(f.watch.set_device_state("c1", STANDBY));
    assert_eq!(f.watch.sweep(t0 + ms(1_500)).await.len(), 1);
    f.handoffs.take();
    assert_eq!(f.metrics.connections_immediate_handoff.get(), 1);

    assert!(f.watch.set_device_state("c1", DEFERRED));
    assert_eq!(f.metrics.connections_immediate_handoff.get(), 0);
    let mut targets = vec!["c1".to_string()];
    f.watch
        .admit_at(&mut targets, &[item("g1", 6)], t0 + ms(2_000));
    assert_eq!(targets, ["c1"]);
    assert!(f.watch.sweep(t0 + ms(6_500)).await.is_empty());
    assert!(f.handoffs.take().is_empty());
    assert_eq!(f.metrics.connections_probe_closed_total.get(), 0);
}

/// 离开 `Deferred`（回到后台自己提示，或回到前台）：从那一刻起写出的帧恢复跟踪，
/// 之前在 `Deferred` 期间写出的不补记。
#[tokio::test]
async fn leaving_deferred_resumes_watching_frames_written_from_then_on() {
    let f = fixture(DeliveryWatchConfig::default());
    f.watch.register("c1", device("u1"), DEFERRED);
    let t0 = Instant::now();
    let mut targets = vec!["c1".to_string()];
    f.watch.admit_at(&mut targets, &[item("g1", 5)], t0);

    assert!(f.watch.set_device_state("c1", STANDBY));
    assert!(f.handoffs.take().is_empty());
    f.watch
        .admit_at(&mut targets, &[item("g1", 6)], t0 + ms(1_000));
    assert_eq!(f.watch.pending("c1"), [item("g1", 6)]);

    // 后台期限 1.5s：只有离开之后写出的那一条超时、交接。
    assert!(f.watch.sweep(t0 + ms(2_400)).await.is_empty());
    assert_eq!(
        f.watch.sweep(t0 + ms(2_500)).await,
        [LinkAction::Ping(Arc::from("c1"))]
    );
    let handoffs = f.handoffs.take();
    assert_eq!(handoffs.len(), 1);
    assert_eq!(pending_of(&handoffs[0]), [("g1".to_string(), 6)]);

    // 回到前台同理。
    assert!(f.watch.set_device_state("c1", DEFERRED));
    assert!(f.watch.set_device_state("c1", DeviceLinkState::FOREGROUND));
    f.watch
        .admit_at(&mut targets, &[item("g1", 7)], t0 + ms(3_000));
    assert_eq!(f.watch.pending("c1"), [item("g1", 7)]);
}

#[tokio::test]
async fn a_standby_connection_times_out_sooner_and_a_known_rtt_tightens_it() {
    let f = fixture(DeliveryWatchConfig::default());
    let t0 = written(&f, "slow", &[item("g1", 5)]);
    assert!(f.watch.set_device_state("slow", STANDBY));
    assert!(f.watch.sweep(t0 + ms(1_400)).await.is_empty());
    assert_eq!(
        f.watch.sweep(t0 + ms(1_500)).await,
        [LinkAction::Ping(Arc::from("slow"))]
    );

    // 往返 50ms 的链路：4 × 50 + 500 = 700ms，抬到下限 1s。
    f.quality
        .record_heartbeat_rtt("fast", "u1", "dev-u1", 50)
        .await;
    let t1 = written(&f, "fast", &[item("g1", 5)]);
    assert!(f.watch.sweep(t1 + ms(999)).await.is_empty());
    assert_eq!(
        f.watch.sweep(t1 + ms(1_000)).await,
        [LinkAction::Ping(Arc::from("fast"))]
    );
}

#[test]
fn the_deadline_follows_state_and_rtt_within_bounds() {
    let watch = detached();
    assert_eq!(watch.ack_deadline(AppState::Active, None), ms(3_000));
    assert_eq!(watch.ack_deadline(AppState::Standby, None), ms(1_500));
    assert_eq!(watch.ack_deadline(AppState::Parking, None), ms(1_500));
    assert_eq!(
        watch.ack_deadline(AppState::Active, Some(ms(50))),
        ms(1_000)
    );
    // 4 × 300 + 500 = 1.7s：前台直接用，后台压到 1.5s。
    assert_eq!(
        watch.ack_deadline(AppState::Active, Some(ms(300))),
        ms(1_700)
    );
    assert_eq!(
        watch.ack_deadline(AppState::Standby, Some(ms(300))),
        ms(1_500)
    );
    assert_eq!(
        watch.ack_deadline(AppState::Active, Some(ms(5_000))),
        ms(3_000)
    );
    assert_eq!(watch.earliest_deadline(), ms(1_000));

    // 上限配得比 1s 下限还小：以上限为准，排期也跟着提前。
    let tight = fixture(DeliveryWatchConfig {
        active_deadline: ms(400),
        standby_deadline: ms(200),
        probe_timeout: ms(100),
    })
    .watch;
    assert_eq!(tight.ack_deadline(AppState::Active, Some(ms(10))), ms(400));
    assert_eq!(tight.earliest_deadline(), ms(200));
}

#[test]
fn a_parking_connection_gets_no_message_frames_and_its_alerts_go_to_push() {
    let f = fixture(DeliveryWatchConfig::default());
    f.watch
        .register("c1", device("u1"), DeviceLinkState::FOREGROUND);
    f.watch
        .register("c2", device("u2"), DeviceLinkState::FOREGROUND);
    assert!(f.watch.set_device_state("c1", PARKING));
    assert_eq!(f.watch.device_state("c1"), Some(PARKING));
    assert!(!f.watch.set_device_state("ghost", PARKING));

    let mut targets = vec!["c1".to_string(), "c2".to_string(), "unknown".to_string()];
    f.watch.admit(&mut targets, &[item("g1", 5)]);
    assert_eq!(targets, ["c2", "unknown"]);
    let handoffs = f.handoffs.take();
    assert_eq!(handoffs.len(), 1);
    assert_eq!(handoffs[0].cause, DeviceHandoffCause::Parked);
    assert_eq!(handoffs[0].connection_id, "c1");
    assert_eq!(pending_of(&handoffs[0]), [("g1".to_string(), 5)]);
    assert_eq!(f.handoffs_counted("parked"), 1);
    assert!(f.watch.pending("c1").is_empty());
    assert_eq!(f.watch.pending("c2"), [item("g1", 5)]);
    // 没在跟踪的连接照常写，但不留任何状态。
    assert_eq!(f.watch.device_state("unknown"), None);

    // 不提示的消息帧同样不再写给托管中的连接，也没有东西要交接。
    let mut targets = vec!["c1".to_string(), "c2".to_string()];
    f.watch.admit(&mut targets, &[]);
    assert_eq!(targets, ["c2"]);
    assert!(f.handoffs.take().is_empty());
}

#[test]
fn a_full_ring_hands_its_oldest_entry_to_push_instead_of_growing() {
    let f = fixture(DeliveryWatchConfig::default());
    f.watch
        .register("c1", device("u1"), DeviceLinkState::FOREGROUND);
    let mut targets = vec!["c1".to_string()];
    for seq in 1..=RING_CAPACITY as u64 {
        f.watch.admit(&mut targets, &[item("g1", seq)]);
    }
    assert!(f.handoffs.take().is_empty());
    assert_eq!(f.watch.pending("c1").len(), RING_CAPACITY);

    f.watch
        .admit(&mut targets, &[item("g1", 65), item("g1", 66)]);
    let handoffs = f.handoffs.take();
    assert_eq!(handoffs.len(), 1, "one handoff per frame, not per entry");
    assert_eq!(handoffs[0].cause, DeviceHandoffCause::AckTimeout);
    assert_eq!(
        pending_of(&handoffs[0]),
        [("g1".to_string(), 1), ("g1".to_string(), 2)]
    );
    let pending = f.watch.pending("c1");
    assert_eq!(pending.len(), RING_CAPACITY);
    assert_eq!(pending.first(), Some(&item("g1", 3)));
    assert_eq!(pending.last(), Some(&item("g1", 66)));
    // 写了 66 帧，这条连接在期限队列里仍然只占一项。
    assert_eq!(f.watch.timer_count(), 1);
}

/// 一次交接最多带一个环的量，留下的是最新的条目。
#[test]
fn a_handoff_never_carries_more_than_one_ring_of_entries() {
    let f = fixture(DeliveryWatchConfig::default());
    f.watch.register("c1", device("u1"), PARKING);
    let frame: Vec<DeliveryItem> = (1..=100).map(|seq| item("g1", seq)).collect();
    let mut targets = vec!["c1".to_string()];
    f.watch.admit(&mut targets, &frame);

    assert!(targets.is_empty());
    let handoffs = f.handoffs.take();
    assert_eq!(handoffs.len(), 1);
    assert_eq!(handoffs[0].pending.len(), RING_CAPACITY);
    assert_eq!(handoffs[0].pending.first().map(|item| item.seq), Some(37));
    assert_eq!(handoffs[0].pending.last().map(|item| item.seq), Some(100));
}

#[tokio::test]
async fn a_disconnect_hands_the_unconfirmed_ring_to_push_and_forgets_the_connection() {
    let f = fixture(DeliveryWatchConfig::default());
    let t0 = written(&f, "lost", &[item("g1", 5)]);
    written(&f, "parked", &[item("g1", 5)]);
    // 托管应答之前写出的帧留在环里；客户端没确认就关了连接。
    assert!(f.watch.set_device_state("parked", PARKING));
    written(&f, "clean", &[item("g1", 5)]);
    f.watch.confirm("clean", &ack("g1", 5));

    f.watch.unregister("lost").await;
    f.watch.unregister("parked").await;
    f.watch.unregister("clean").await;
    f.watch.unregister("never-registered").await;

    let handoffs = f.handoffs.take();
    let causes: Vec<(String, DeviceHandoffCause)> = handoffs
        .iter()
        .map(|handoff| (handoff.connection_id.clone(), handoff.cause))
        .collect();
    assert_eq!(
        causes,
        [
            ("lost".to_string(), DeviceHandoffCause::LinkLost),
            ("parked".to_string(), DeviceHandoffCause::Parked),
        ]
    );
    assert_eq!(pending_of(&handoffs[0]), [("g1".to_string(), 5)]);
    assert_eq!(f.handoffs_counted("link_lost"), 1);
    assert_eq!(f.handoffs_counted("parked"), 1);

    for connection_id in ["lost", "parked", "clean"] {
        assert_eq!(f.watch.device_state(connection_id), None);
    }
    // 留在期限队列里的旧项到点后自行消失，不再产生动作。
    assert!(f.watch.sweep(t0 + ms(60_000)).await.is_empty());
    assert_eq!(f.watch.timer_count(), 0);
    assert!(f.handoffs.take().is_empty());
    assert!(f.probe.pings.lock().unwrap().is_empty());
    assert!(f.probe.closes.lock().unwrap().is_empty());
}

#[tokio::test]
async fn timeout_actions_reach_the_link() {
    let f = fixture(DeliveryWatchConfig::default());
    f.watch.dispatch(vec![
        LinkAction::Ping(Arc::from("c1")),
        LinkAction::Close(Arc::from("c2")),
    ]);
    for _ in 0..100 {
        if !f.probe.pings.lock().unwrap().is_empty() && !f.probe.closes.lock().unwrap().is_empty() {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(*f.probe.pings.lock().unwrap(), ["c1"]);
    assert_eq!(*f.probe.closes.lock().unwrap(), ["c2"]);
}

#[test]
fn only_alerting_content_the_client_can_confirm_is_watched() {
    let text = Message {
        server_id: "m1".to_string(),
        conversation_id: "g1".to_string(),
        conversation_seq: 7,
        ..Default::default()
    };
    let silent_fact = Message {
        conversation_seq: 8,
        content: Some(MessageContent {
            content: Some(Content::Notification(NotificationContent::default())),
        }),
        ..text.clone()
    };
    // 没有 seq 也没有消息 ID：客户端无从确认。
    let unidentified = Message {
        conversation_seq: 0,
        server_id: String::new(),
        ..text.clone()
    };
    assert_eq!(
        DeliveryItem::from_messages(&[text.clone(), silent_fact, unidentified]),
        [DeliveryItem::new("g1", 7, "m1")]
    );

    let message_event = Event {
        conversation_id: "g1".to_string(),
        conversation_seq: 7,
        r#type: EventType::EventMessage as i32,
        payload: Some(EventPayload::Message(text)),
        ..Default::default()
    };
    let read_receipt = Event {
        conversation_id: "g1".to_string(),
        conversation_seq: 8,
        r#type: EventType::EventReadReceipt as i32,
        ..Default::default()
    };
    assert_eq!(
        DeliveryItem::from_events(&[message_event, read_receipt]),
        [DeliveryItem::new("g1", 7, "m1")]
    );
    // 纯水位通知（没有内联事件）不跟踪。
    assert!(DeliveryItem::from_events(&[]).is_empty());
}

/// r17（R5）：个人通知（收件箱）不分配会话 seq，也要按消息 ID 进确认环：在线却被冻结的设备等不到
/// 确认就交接给推送。现在 seq 为 0 的一律不跟踪，提示丢失，收件箱又不同步。
#[tokio::test]
async fn a_personal_notice_without_a_seq_is_watched_by_its_message_id() {
    let notice = Message {
        server_id: "n-1".to_string(),
        conversation_id: "inbox:u1".to_string(),
        conversation_seq: 0,
        content: Some(MessageContent {
            content: Some(Content::Notification(NotificationContent {
                title: "title".to_string(),
                body: "body".to_string(),
                show_in_list: true,
                show_badge: true,
                play_sound: true,
                ..Default::default()
            })),
        }),
        ..Default::default()
    };
    let items = DeliveryItem::from_messages(std::slice::from_ref(&notice));
    assert_eq!(
        items,
        [DeliveryItem::new("inbox:u1", 0, "n-1")],
        "R5: a personal notice has no seq and is never watched, so a frozen online device loses it"
    );

    let f = fixture(DeliveryWatchConfig::default());
    let t0 = written(&f, "c1", &items);
    f.watch.sweep(t0 + ms(3_000)).await;
    let handoffs = f.handoffs.take();
    assert_eq!(handoffs.len(), 1);
    assert_eq!(handoffs[0].pending[0].message_id, "n-1");
}

/// R5：没有 seq 的个人通知只认逐条点到它的消息 ID：同会话按 seq 的确认、点到别的消息的确认
/// 都清不掉它，否则一条确认会把还没提示的通知一起清掉。
#[test]
fn a_personal_notice_is_confirmed_only_by_its_message_id() {
    let f = fixture(DeliveryWatchConfig::default());
    let notice = |id: &str| DeliveryItem::new("inbox:u1", 0, id);
    written(&f, "c1", &[notice("n-1"), notice("n-2")]);
    let by_ids = |ids: &[&str]| DeliveryAck {
        conversation_id: "inbox:u1".to_string(),
        server_msg_ids: ids.iter().map(ToString::to_string).collect(),
        ..Default::default()
    };

    f.watch.confirm("c1", &ack("inbox:u1", 0));
    f.watch.confirm("c1", &ack("inbox:u1", u64::MAX));
    f.watch.confirm("c1", &by_ids(&["n-9"]));
    assert_eq!(f.watch.pending("c1"), [notice("n-1"), notice("n-2")]);

    f.watch.confirm("c1", &by_ids(&["n-1"]));
    assert_eq!(f.watch.pending("c1"), [notice("n-2")]);
    f.watch.confirm("c1", &by_ids(&["n-2"]));
    assert!(f.watch.pending("c1").is_empty());
    assert!(f.handoffs.take().is_empty());
}
