//! 数据发送领域服务
//!
//! DATA 通道上行包已由入口层转成 [`ClientPacket`]：同步请求、业务自定义数据、轻量信令、能力声明。

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use flare_im_core_contracts::Ctx;
use flare_im_core_contracts::constants::user_inbox::{
    is_user_inbox_conversation_id, user_inbox_conversation_id,
};
use flare_im_transport::error::{Result, TransportError};

use crate::application::commands::SendDataCommand;
use crate::application::handlers::{RealtimeControlRelay, SyncService};
use crate::domain::aggregate::{
    ClientPacket, RealtimeControl, RealtimeFrame, RealtimeKind, SettingsChanged, SyncRequest,
    TypingAggregate,
};
use crate::domain::ports::{IDataCommandPort, IRealtimeBroadcastPort};

const TYPING_EMIT_MS_ENV: &str = "FLARE_CORE_ACCESS_GATEWAY_TYPING_COALESCE_MS";
const DEFAULT_TYPING_EMIT_MS: u64 = 1000;
const TYPING_TTL_MS_ENV: &str = "FLARE_CORE_ACCESS_GATEWAY_TYPING_TTL_MS";
const DEFAULT_TYPING_TTL_MS: u64 = 6000;
const TYPING_SAMPLE_CAP: usize = 6;
const TYPING_AGG_MAX_CONVERSATIONS: usize = 65536;

#[derive(Default)]
struct ConversationTypingState {
    users: HashMap<String, Instant>,
    last_emit: Option<Instant>,
}

/// 网关 typing 聚合器（超大群"N 人正在输入"+ 风暴防护）：按会话维护当前正在输入用户集合（带 TTL），
/// 按会话节流发射一条聚合包（采样 user_ids + 总数），把"逐键"与"人数"两个维度都压成 ≤1 条/窗口/会话。
/// `typing=false`(stop) 立即发射以及时反映停止。进程内 Mutex<HashMap>；有界 + 惰性清理。窗口=0 退化为每条都发。
struct TypingAggregator {
    emit_window: Duration,
    ttl: Duration,
    state: Mutex<HashMap<(String, String), ConversationTypingState>>,
}

impl TypingAggregator {
    fn from_env() -> Self {
        let emit_ms = std::env::var(TYPING_EMIT_MS_ENV)
            .ok()
            .and_then(|raw| raw.trim().parse::<u64>().ok())
            .unwrap_or(DEFAULT_TYPING_EMIT_MS);
        let ttl_ms = std::env::var(TYPING_TTL_MS_ENV)
            .ok()
            .and_then(|raw| raw.trim().parse::<u64>().ok())
            .unwrap_or(DEFAULT_TYPING_TTL_MS);
        Self {
            emit_window: Duration::from_millis(emit_ms),
            ttl: Duration::from_millis(ttl_ms.max(emit_ms)),
            state: Mutex::new(HashMap::new()),
        }
    }

    /// 观察一条上行 typing，更新会话集合并按节流决定是否发射聚合包。
    /// 返回 `Some(aggregate)` 表示应向会话订阅者下发该聚合；`None` 表示窗口内折叠（仅更新集合）。
    fn observe(
        &self,
        tenant_id: &str,
        conversation_id: &str,
        user_id: &str,
        typing: bool,
    ) -> Option<TypingAggregate> {
        let now = Instant::now();
        let mut guard = self.state.lock().ok()?;
        let key = (tenant_id.to_string(), conversation_id.to_string());

        if guard.len() >= TYPING_AGG_MAX_CONVERSATIONS && !guard.contains_key(&key) {
            let ttl = self.ttl;
            guard.retain(|_, st| st.users.values().any(|ts| now.duration_since(*ts) < ttl));
        }

        let ttl = self.ttl;
        let entry = guard.entry(key.clone()).or_default();
        if typing {
            if !user_id.is_empty() {
                entry.users.insert(user_id.to_string(), now);
            }
        } else {
            entry.users.remove(user_id);
        }
        entry.users.retain(|_, ts| now.duration_since(*ts) < ttl);

        // 命名要照着含义来：这是「本次允许发射吗」，不是「被节流了吗」。
        // 原来叫 throttled 而判断写成 `if typing && !throttled { fold }` ——
        // 读起来像"没被节流就折叠"，与实际行为相反，迟早有人照字面改错。
        let may_emit = self.emit_window.is_zero()
            || entry
                .last_emit
                .is_none_or(|last| now.duration_since(last) >= self.emit_window);
        // stop 立即发射（及时反映停止）；typing 在窗口内折叠。
        if typing && !may_emit {
            return None;
        }
        entry.last_emit = Some(now);

        let mut user_ids: Vec<String> = entry
            .users
            .keys()
            .take(TYPING_SAMPLE_CAP)
            .cloned()
            .collect();
        user_ids.sort();
        let typing_count = entry.users.len() as u32;
        let is_empty = entry.users.is_empty();
        if is_empty {
            guard.remove(&key);
        }
        Some(TypingAggregate {
            conversation_id: conversation_id.to_string(),
            typing_user_ids: user_ids,
            typing_count,
            occurred_at_ms: chrono::Utc::now().timestamp_millis(),
        })
    }
}

pub struct SendDataDomainService {
    data_port: Arc<dyn IDataCommandPort>,
    sync_service: Arc<SyncService>,
    /// 轻量信令直转（本节点的会话在线订阅集合内）。与对等节点收到 `RelayRealtimeControl` 后走的是
    /// **同一份实现**：两边的语义必须逐字相同。
    relay: Arc<RealtimeControlRelay>,
    /// 把同一帧广播给其余网关节点。订阅表是本节点局部的，不广播就只有同节点的人能看见。
    broadcast: Arc<dyn IRealtimeBroadcastPort>,
    /// typing 聚合器（超大群"N 人正在输入" + 风暴防护）。
    typing_aggregator: TypingAggregator,
}

impl SendDataDomainService {
    pub fn new(
        data_port: Arc<dyn IDataCommandPort>,
        sync_service: Arc<SyncService>,
        relay: Arc<RealtimeControlRelay>,
        broadcast: Arc<dyn IRealtimeBroadcastPort>,
    ) -> Self {
        Self {
            data_port,
            sync_service,
            relay,
            broadcast,
            typing_aggregator: TypingAggregator::from_env(),
        }
    }

    pub async fn execute(&self, tx: &Ctx, cmd: &SendDataCommand) -> Result<Option<Vec<u8>>> {
        match &cmd.packet {
            ClientPacket::Sync(sync) => self
                .forward_sync(tx, &cmd.connection_id, sync.clone())
                .await
                .map(Some),
            ClientPacket::UserCustom(data) => self
                .data_port
                .send_data(tx, data.clone())
                .await
                .map_err(|e| TransportError::system(format!("send_data failed: {e}"))),
            ClientPacket::Capability => Ok(None),
            ClientPacket::RealtimeControl(rc) => {
                // 轻量信令（typing/presence/已读光标）：网关在会话在线订阅集合内**直转**，
                // 绝不入 NATS/持久化/ACK；丢失可接受、最新覆盖旧。复杂度 O(本节点在线/会话)。
                self.relay_realtime_control(tx, &cmd.connection_id, rc)
                    .await;
                Ok(None)
            }
        }
    }

    /// 转发同步请求，返回回给发起连接的 DATA 载荷；写成了需要多端收敛的设置时顺带发信号。
    async fn forward_sync(
        &self,
        tx: &Ctx,
        connection_id: &str,
        sync: SyncRequest,
    ) -> Result<Vec<u8>> {
        let sync_payload = sync.kind.name();
        let signal_scope = sync.kind.settings_scope();
        tracing::trace!(
            connection_id = %connection_id,
            sync_payload,
            "DATA SYNC_REQUEST → forward"
        );
        // 单次 sync_request 的服务端耗时。客户端引导阶段会**串行**发十几次
        // sync_request，每次的服务端耗时直接叠加成首屏时延（线上实测响应间隔
        // p50 407ms、max 2189ms，而 TCP RTT 只有 1ms）。此前这条链路上一个
        // 耗时数字都没有，只能看到客户端在等、看不到等在哪个 sync 变体上。
        let started = Instant::now();
        let forwarded = self.sync_service.execute(tx, connection_id, sync).await;
        let elapsed_ms = started.elapsed().as_millis();
        if elapsed_ms >= sync_slow_log_threshold_ms() {
            tracing::info!(
                connection_id = %connection_id,
                sync_payload,
                elapsed_ms = elapsed_ms as u64,
                ok = forwarded.is_ok(),
                "slow sync_request"
            );
        }
        let forwarded = forwarded?;
        if let Some(signal) = signal_scope
            .zip(forwarded.settings_written.as_ref())
            .and_then(|(scope, written)| SettingsChanged::from_write(scope, written))
        {
            self.announce_settings_change(tx, connection_id, signal);
        }
        Ok(forwarded.reply)
    }

    /// 在会话在线订阅集合内直转轻量信令。
    /// - typing：经 [`TypingAggregator`] 聚合为"N 人正在输入"聚合包，按会话节流后下发给**全部**在线订阅者
    ///   （含正在输入者自身，客户端按自身 user_id 过滤显示）；窗口内折叠则不发。
    /// - presence/custom：原样直转给**其他**在线订阅者（排除发送方）。
    ///
    /// 直转之后还要**广播给其余网关节点**：订阅表是本节点局部的，只发本地的话，对端在另一台网关上
    /// 就永远看不到这条信号。广播的频率由聚合窗口决定（默认 1 条/秒/会话），不由按键决定。
    ///
    /// 不调 `ensure_conversation_members_subscribed`（高频，依赖消息活动已建立的订阅；
    /// 未订阅者收不到属有损语义）。
    async fn relay_realtime_control(
        &self,
        tx: &Ctx,
        sender_connection_id: &str,
        rc: &RealtimeControl,
    ) {
        let conversation_id = rc.conversation_id();
        if conversation_id.is_empty() {
            return;
        }
        // 用户的 用户收件箱只承载服务端发的帧（如设置变更信号），客户端发往任何收件箱的实时帧
        // 一律丢弃：否则谁都能往别人的收件箱塞一帧冒充服务端。
        if is_user_inbox_conversation_id(&conversation_id) {
            return;
        }
        let Some(origin) = tx.get_data::<crate::domain::aggregate::AuthenticatedConnectionOrigin>()
        else {
            return;
        };
        let Some(tenant_id) = tx.tenant_id().filter(|tenant| {
            !tenant.is_empty()
                && flare_im_core_contracts::tenant::normalize_tenant_id(tenant) == *tenant
        }) else {
            return;
        };
        if origin.connection_id() != sender_connection_id
            || origin.tenant_id() != tenant_id
            || tx.user_id() != Some(origin.user_id())
        {
            return;
        }
        // 聚合包只能由网关生成，客户端不能伪造其他用户的 typing 列表。
        let (relay_payload, include_sender) = match &rc.kind {
            RealtimeKind::TypingAggregate => return,
            RealtimeKind::Typing {
                user_id, typing, ..
            } => {
                if user_id != origin.user_id() {
                    return;
                }
                // 超大群"N 人正在输入"聚合 + 风暴防护：逐键与人数两维都压成 ≤1 条/窗口/会话。
                let Some(aggregate) =
                    self.typing_aggregator
                        .observe(tenant_id, &conversation_id, user_id, *typing)
                else {
                    return; // 窗口内折叠
                };
                (
                    self.broadcast
                        .encode_frame(&RealtimeFrame::TypingAggregate(aggregate)),
                    true,
                )
            }
            RealtimeKind::Opaque => (rc.raw.clone(), false),
        };

        self.relay
            .relay_locally(
                tx,
                &conversation_id,
                relay_payload.clone(),
                if include_sender {
                    None
                } else {
                    Some(sender_connection_id)
                },
            )
            .await;
        // 本节点没有订阅者不代表别处没有：广播与本地投递数无关，否则「两个人各在一台网关上」
        // 这个最常见的情形恰好一条都收不到。
        self.broadcast
            .broadcast(tx, &conversation_id, relay_payload)
            .await;
    }

    /// 告诉该用户其余在线连接去重新读设置：在他自己的 用户收件箱上发一帧
    /// 设置变更信号（本节点直转，排除发起写入的连接；再广播给其余网关节点）。只在线、
    /// 尽力而为，后台发送，不拖慢写入的应答；发不出去只记 trace，设置本身已经写成功。
    fn announce_settings_change(&self, tx: &Ctx, connection_id: &str, signal: SettingsChanged) {
        let Some(origin) = tx.get_data::<crate::domain::aggregate::AuthenticatedConnectionOrigin>()
        else {
            return;
        };
        if tx.user_id() != Some(origin.user_id()) || tx.tenant_id() != Some(origin.tenant_id()) {
            return;
        }
        let inbox = user_inbox_conversation_id(origin.user_id());
        let packet = self
            .broadcast
            .encode_frame(&RealtimeFrame::SettingsChanged {
                inbox: inbox.clone(),
                signal,
            });
        let relay = self.relay.clone();
        let broadcast = self.broadcast.clone();
        let tx = tx.clone();
        let connection_id = connection_id.to_string();
        tokio::spawn(async move {
            relay
                .relay_locally(&tx, &inbox, packet.clone(), Some(connection_id.as_str()))
                .await;
            broadcast.broadcast(&tx, &inbox, packet).await;
        });
    }
}

/// 慢 `sync_request` 日志阈值（毫秒），env `FLARE_CORE_SYNC_SLOW_LOG_MS`，默认 100。
/// 设为 0 则每次都记（排障用，生产别开）。
fn sync_slow_log_threshold_ms() -> u128 {
    static VALUE: OnceLock<u128> = OnceLock::new();
    *VALUE.get_or_init(|| {
        parse_slow_log_ms(std::env::var("FLARE_CORE_SYNC_SLOW_LOG_MS").ok().as_deref())
    })
}

/// 拆成纯函数是为了能测：非法值必须回落到默认阈值，而不是变成 0
/// （0 等于给每条 sync_request 都写一行日志，生产上会把真正的错误淹掉）。
fn parse_slow_log_ms(raw: Option<&str>) -> u128 {
    const DEFAULT_MS: u128 = 100;
    match raw {
        Some(v) => v.trim().parse::<u128>().unwrap_or(DEFAULT_MS),
        None => DEFAULT_MS,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    // 直转与广播的断言要自己造订阅表；生产路径上它由组合根注入。
    use crate::application::handlers::ConversationSubscriptionRegistry;

    #[test]
    fn slow_log_threshold_defaults_and_rejects_garbage() {
        assert_eq!(parse_slow_log_ms(None), 100);
        assert_eq!(parse_slow_log_ms(Some("250")), 250);
        assert_eq!(parse_slow_log_ms(Some(" 250 ")), 250);
        // 0 是合法的显式取值（排障时全量记录）
        assert_eq!(parse_slow_log_ms(Some("0")), 0);
        // 非法值必须回落到默认，绝不能变成 0：那会给每条 sync_request 写一行日志
        assert_eq!(parse_slow_log_ms(Some("abc")), 100);
        assert_eq!(parse_slow_log_ms(Some("")), 100);
        assert_eq!(parse_slow_log_ms(Some("-5")), 100);
    }

    use crate::domain::aggregate::{
        SettingsScope, SettingsWritten, SyncForwarded, SyncKind, SyncRequest,
    };
    use crate::domain::ports::{IPushPort, ISyncPort};
    use async_trait::async_trait;
    use std::sync::Mutex;

    /// 一次推送调用的捕获记录：(接收者 user_ids, 事件类型, 负载)。
    type PushCall = (Vec<String>, i32, Vec<u8>);

    #[derive(Default)]
    struct CapturingPushPort {
        calls: Mutex<Vec<PushCall>>,
    }

    type PushResult<T> = flare_im_server_runtime::error::Result<T>;

    #[async_trait]
    impl IPushPort for CapturingPushPort {
        async fn push_message_to_user(&self, _: &Ctx, _: &str, _: Vec<u8>) -> PushResult<()> {
            Ok(())
        }
        async fn push_message_to_connection(&self, _: &Ctx, _: &str, _: Vec<u8>) -> PushResult<()> {
            Ok(())
        }
        async fn push_payload_to_connection(
            &self,
            _: &Ctx,
            _: &str,
            _: i32,
            _: Vec<u8>,
        ) -> PushResult<()> {
            Ok(())
        }
        async fn push_payload_to_user(
            &self,
            _: &Ctx,
            _: &str,
            _: i32,
            _: Vec<u8>,
        ) -> PushResult<()> {
            Ok(())
        }
        async fn push_payload_to_connections(
            &self,
            _: &Ctx,
            connection_ids: &[String],
            payload_type: i32,
            payload: Vec<u8>,
        ) -> PushResult<(i32, i32)> {
            self.calls.lock().expect("calls mutex poisoned").push((
                connection_ids.to_vec(),
                payload_type,
                payload,
            ));
            Ok((connection_ids.len() as i32, 0))
        }
    }

    /// 记下每一次跨节点广播与每一帧网关生成的帧。广播是这轮修的东西，所以必须能被断言，
    /// 而不是「看起来发了」。编码成帧的 Debug 文本，好让断言比对字节一致。
    #[derive(Default)]
    struct CapturingBroadcast {
        calls: Mutex<Vec<(String, Vec<u8>)>>,
        frames: Mutex<Vec<RealtimeFrame>>,
    }

    impl CapturingBroadcast {
        fn frames(&self) -> Vec<RealtimeFrame> {
            self.frames.lock().expect("frames mutex poisoned").clone()
        }
    }

    #[async_trait]
    impl IRealtimeBroadcastPort for CapturingBroadcast {
        fn encode_frame(&self, frame: &RealtimeFrame) -> Vec<u8> {
            self.frames
                .lock()
                .expect("frames mutex poisoned")
                .push(frame.clone());
            format!("{frame:?}").into_bytes()
        }

        async fn broadcast(&self, _tx: &Ctx, conversation_id: &str, packet: Vec<u8>) {
            self.calls
                .lock()
                .expect("broadcast mutex poisoned")
                .push((conversation_id.to_string(), packet));
        }
    }

    /// 组装一个「本地直转 + 跨节点广播」都可观察的服务。
    fn service_with(
        registry: Arc<ConversationSubscriptionRegistry>,
    ) -> (
        SendDataDomainService,
        Arc<CapturingPushPort>,
        Arc<CapturingBroadcast>,
    ) {
        let push = Arc::new(CapturingPushPort::default());
        let broadcast = Arc::new(CapturingBroadcast::default());
        let service = SendDataDomainService::new(
            Arc::new(NoopDataPort),
            Arc::new(SyncService::new(Arc::new(NoopSyncPort))),
            Arc::new(RealtimeControlRelay::new(registry, push.clone())),
            broadcast.clone(),
        );
        (service, push, broadcast)
    }

    struct NoopDataPort;
    #[async_trait]
    impl IDataCommandPort for NoopDataPort {
        async fn send_data(
            &self,
            _: &Ctx,
            _: Vec<u8>,
        ) -> flare_im_server_runtime::error::Result<Option<Vec<u8>>> {
            Ok(None)
        }
    }

    struct NoopSyncPort;
    #[async_trait]
    impl ISyncPort for NoopSyncPort {
        async fn forward_sync(
            &self,
            _: &Ctx,
            _: Vec<u8>,
        ) -> flare_im_server_runtime::error::Result<SyncForwarded> {
            unreachable!("sync not exercised in typing relay test")
        }
    }

    fn typing_packet(conversation_id: &str, user_id: &str, typing: bool) -> ClientPacket {
        ClientPacket::RealtimeControl(RealtimeControl {
            conversation_id: Some(conversation_id.to_string()),
            kind: RealtimeKind::Typing {
                conversation_id: conversation_id.to_string(),
                user_id: user_id.to_string(),
                typing,
            },
            raw: b"typing".to_vec(),
        })
    }

    fn authenticated_ctx(connection_id: &str, user_id: &str, tenant_id: &str) -> Ctx {
        Arc::new(
            flare_im_server_runtime::Context::root()
                .with_tenant_id(tenant_id)
                .with_user_id(user_id)
                .insert_data(
                    crate::domain::aggregate::AuthenticatedConnectionOrigin::new(
                        connection_id.to_string(),
                        user_id.to_string(),
                        tenant_id.to_string(),
                    ),
                ),
        )
    }

    #[tokio::test]
    async fn typing_emits_aggregate_to_all_subscribers() {
        let registry = Arc::new(ConversationSubscriptionRegistry::new());
        registry.join("t1", "conv-1", "conn-sender");
        registry.join("t1", "conv-1", "conn-b");
        registry.join("t1", "conv-1", "conn-c");

        let (service, push, broadcast) = service_with(registry);

        let cmd = SendDataCommand::new(
            "conn-sender".to_string(),
            typing_packet("conv-1", "u-sender", true),
            0,
        );
        let ctx = authenticated_ctx("conn-sender", "u-sender", "t1");

        let reply = service.execute(&ctx, &cmd).await.expect("relay ok");
        assert!(
            reply.is_none(),
            "ephemeral typing must not produce a DATA reply"
        );

        let calls = push.calls.lock().expect("calls mutex poisoned");
        assert_eq!(calls.len(), 1, "exactly one aggregate relay push");
        let (mut targets, payload_type, payload) = calls[0].clone();
        targets.sort();
        assert_eq!(
            targets,
            vec![
                "conn-b".to_string(),
                "conn-c".to_string(),
                "conn-sender".to_string()
            ],
            "aggregate relayed to all online subscribers (client filters self)"
        );
        assert_eq!(
            payload_type,
            flare_im_transport::protocol::payload_command::Type::Data as i32,
            "typing aggregate relayed on DATA channel"
        );
        let frames = broadcast.frames();
        let [RealtimeFrame::TypingAggregate(agg)] = frames.as_slice() else {
            panic!("expected one typing aggregate frame, got {frames:?}");
        };
        assert_eq!(agg.conversation_id, "conv-1");
        assert_eq!(agg.typing_count, 1);
        assert_eq!(agg.typing_user_ids, vec!["u-sender".to_string()]);

        // 同一帧还要广播给其余网关节点，否则对端在另一台网关上就永远看不到。
        let broadcasts = broadcast.calls.lock().expect("broadcast mutex poisoned");
        assert_eq!(broadcasts.len(), 1, "exactly one cross-node broadcast");
        assert_eq!(broadcasts[0].0, "conv-1");
        assert_eq!(
            broadcasts[0].1, payload,
            "peers get the same frame the local subscribers got"
        );
    }

    #[tokio::test]
    async fn same_conversation_id_in_another_tenant_never_receives_realtime_frames() {
        let registry = Arc::new(ConversationSubscriptionRegistry::new());
        registry.join("t1", "same", "conn-alice");
        registry.join("t2", "same", "conn-bob");
        let (service, push, _) = service_with(registry);
        let ctx = authenticated_ctx("conn-alice", "alice", "t1");
        let cmd = SendDataCommand::new(
            "conn-alice".to_string(),
            typing_packet("same", "alice", true),
            0,
        );
        service.execute(&ctx, &cmd).await.expect("relay");
        let calls = push.calls.lock().expect("calls mutex poisoned");
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, ["conn-alice"]);
    }

    #[tokio::test]
    async fn forged_realtime_identity_without_authenticated_origin_is_not_relayed() {
        let registry = Arc::new(ConversationSubscriptionRegistry::new());
        registry.join("t1", "same", "conn-bob");
        let (service, push, broadcast) = service_with(registry);
        let forged: Ctx = Arc::new(
            flare_im_server_runtime::Context::root()
                .with_tenant_id("t1")
                .with_user_id("alice"),
        );
        let cmd = SendDataCommand::new(
            "conn-alice".to_string(),
            typing_packet("same", "alice", true),
            0,
        );
        service
            .execute(&forged, &cmd)
            .await
            .expect("ephemeral drop");
        assert!(push.calls.lock().expect("calls mutex poisoned").is_empty());
        assert!(
            broadcast
                .calls
                .lock()
                .expect("calls mutex poisoned")
                .is_empty()
        );
    }

    #[tokio::test]
    async fn typing_is_broadcast_even_when_this_node_has_nobody_to_tell() {
        // 这正是本轮要修的那个场景：Alice 在 A 节点、Bob 在 B 节点。A 节点除了 Alice 自己没有别人，
        // 从前就到此为止——于是 Bob 永远看不到 Alice 在打字。
        let registry = Arc::new(ConversationSubscriptionRegistry::new());
        registry.join("t1", "conv-1", "conn-sender");
        let (service, _push, broadcast) = service_with(registry);

        let cmd = SendDataCommand::new(
            "conn-sender".to_string(),
            typing_packet("conv-1", "u-sender", true),
            0,
        );
        let ctx = authenticated_ctx("conn-sender", "u-sender", "t1");
        service.execute(&ctx, &cmd).await.expect("relay ok");

        let broadcasts = broadcast.calls.lock().expect("broadcast mutex poisoned");
        assert_eq!(
            broadcasts.len(),
            1,
            "a node with no other local subscriber must still tell its peers"
        );
        assert_eq!(broadcasts[0].0, "conv-1");
    }

    #[tokio::test]
    async fn a_folded_typing_keystroke_is_neither_relayed_nor_broadcast() {
        // 聚合窗口内折叠的那些不发：广播频率由窗口决定（默认 1 条/秒/会话），不由按键决定。
        let registry = Arc::new(ConversationSubscriptionRegistry::new());
        registry.join("t1", "conv-1", "conn-sender");
        registry.join("t1", "conv-1", "conn-b");
        let (service, push, broadcast) = service_with(registry);
        let ctx = authenticated_ctx("conn-sender", "u-sender", "t1");

        for _ in 0..5 {
            let cmd = SendDataCommand::new(
                "conn-sender".to_string(),
                typing_packet("conv-1", "u-sender", true),
                0,
            );
            service.execute(&ctx, &cmd).await.expect("relay ok");
        }

        assert_eq!(
            push.calls.lock().expect("calls mutex poisoned").len(),
            1,
            "five keystrokes, one relay"
        );
        assert_eq!(
            broadcast
                .calls
                .lock()
                .expect("broadcast mutex poisoned")
                .len(),
            1,
            "five keystrokes, one broadcast"
        );
    }

    #[tokio::test]
    async fn a_signal_without_a_conversation_goes_nowhere() {
        let registry = Arc::new(ConversationSubscriptionRegistry::new());
        registry.join("t1", "conv-1", "conn-b");
        let (service, push, broadcast) = service_with(registry);

        let cmd = SendDataCommand::new(
            "conn-sender".to_string(),
            typing_packet("", "u-sender", true),
            0,
        );
        let ctx = authenticated_ctx("conn-sender", "u-sender", "t1");
        service.execute(&ctx, &cmd).await.expect("relay ok");

        assert!(push.calls.lock().expect("calls mutex poisoned").is_empty());
        assert!(
            broadcast
                .calls
                .lock()
                .expect("broadcast mutex poisoned")
                .is_empty(),
            "an unaddressed frame must not be broadcast either"
        );
    }

    #[test]
    fn typing_aggregator_folds_within_window_and_emits_stop_immediately() {
        let aggregator = TypingAggregator {
            emit_window: Duration::from_millis(1000),
            ttl: Duration::from_millis(6000),
            state: Mutex::new(HashMap::new()),
        };
        // 首条 typing → 发射，集合 {u1}
        let first = aggregator
            .observe("t1", "c", "u1", true)
            .expect("first emits");
        assert_eq!(first.typing_count, 1);
        assert_eq!(first.typing_user_ids, vec!["u1".to_string()]);
        // 窗口内第二个用户 typing → 折叠（不发），但集合更新为 {u1,u2}
        assert!(
            aggregator.observe("t1", "c", "u2", true).is_none(),
            "second typing within window is folded"
        );
        // stop 立即发射，反映当前集合（u2 移除后 = {u1}）
        let stop = aggregator
            .observe("t1", "c", "u2", false)
            .expect("stop emits");
        assert_eq!(stop.typing_count, 1);
        assert_eq!(stop.typing_user_ids, vec!["u1".to_string()]);
        // 不同会话独立、立即发射
        assert!(aggregator.observe("t1", "c2", "u1", true).is_some());
        assert!(aggregator.observe("t2", "c", "u2", true).is_some());
    }

    #[test]
    fn typing_aggregator_window_zero_emits_every_event() {
        let aggregator = TypingAggregator {
            emit_window: Duration::ZERO,
            ttl: Duration::from_millis(6000),
            state: Mutex::new(HashMap::new()),
        };
        assert!(aggregator.observe("t1", "c", "u1", true).is_some());
        assert!(
            aggregator.observe("t1", "c", "u2", true).is_some(),
            "window=0 emits on every event"
        );
    }

    /// 发送方是本节点唯一订阅者时：本地没人可发（发送方自己被排除），但**对等节点仍要收到**——
    /// 「本节点没人」和「没人」是两回事，这正是这轮修掉的那个假设。
    #[tokio::test]
    async fn a_signal_with_no_local_audience_still_reaches_the_peers() {
        let registry = Arc::new(ConversationSubscriptionRegistry::new());
        registry.join("t1", "conv-1", "conn-sender");
        let (service, push, broadcast) = service_with(registry);
        let packet = ClientPacket::RealtimeControl(RealtimeControl {
            conversation_id: Some("conv-1".to_string()),
            kind: RealtimeKind::Opaque,
            raw: b"opaque".to_vec(),
        });
        let cmd = SendDataCommand::new("conn-sender".to_string(), packet, 0);
        let ctx = authenticated_ctx("conn-sender", "u-sender", "t1");
        service.execute(&ctx, &cmd).await.expect("noop ok");
        assert!(
            push.calls.lock().expect("calls mutex poisoned").is_empty(),
            "no local relay when the sender is this node's only subscriber"
        );
        assert_eq!(
            broadcast
                .calls
                .lock()
                .expect("broadcast mutex poisoned")
                .len(),
            1,
            "peers may have subscribers this node knows nothing about"
        );
    }

    /// 同步端口固定回一个结果，用来驱动「写入成功之后」的分支。
    struct FixedSyncPort(Option<SettingsWritten>);

    #[async_trait]
    impl ISyncPort for FixedSyncPort {
        async fn forward_sync(
            &self,
            _: &Ctx,
            _: Vec<u8>,
        ) -> flare_im_server_runtime::error::Result<SyncForwarded> {
            Ok(SyncForwarded {
                reply: b"sync-reply".to_vec(),
                settings_written: self.0.clone(),
            })
        }
    }

    fn service_answering(
        registry: Arc<ConversationSubscriptionRegistry>,
        response: Option<SettingsWritten>,
    ) -> (
        SendDataDomainService,
        Arc<CapturingPushPort>,
        Arc<CapturingBroadcast>,
    ) {
        let push = Arc::new(CapturingPushPort::default());
        let broadcast = Arc::new(CapturingBroadcast::default());
        let service = SendDataDomainService::new(
            Arc::new(NoopDataPort),
            Arc::new(SyncService::new(Arc::new(FixedSyncPort(response)))),
            Arc::new(RealtimeControlRelay::new(registry, push.clone())),
            broadcast.clone(),
        );
        (service, push, broadcast)
    }

    fn sync_request(kind: SyncKind) -> ClientPacket {
        ClientPacket::Sync(SyncRequest {
            kind,
            body: b"sync".to_vec(),
        })
    }

    fn notification_settings_written(version: u64) -> Option<SettingsWritten> {
        Some(SettingsWritten::User { version })
    }

    fn conversation_settings_written(version: u64) -> Option<SettingsWritten> {
        Some(SettingsWritten::Conversation {
            version,
            notify_all: true,
        })
    }

    /// 信号在后台发：让出几次调度，等它跑完。
    async fn settle() {
        for _ in 0..50 {
            tokio::task::yield_now().await;
        }
    }

    /// 取出网关生成的那一帧设置变更信号。
    fn the_signal(broadcast: &CapturingBroadcast) -> (String, SettingsChanged) {
        let frames = broadcast.frames();
        let [RealtimeFrame::SettingsChanged { inbox, signal }] = frames.as_slice() else {
            panic!("expected one settings signal frame, got {frames:?}");
        };
        (inbox.clone(), signal.clone())
    }

    /// 改了用户级通知设置：该用户其余在线连接在自己的 用户收件箱上收到一帧信号（发起写入的连接
    /// 与别的用户都收不到），同一帧广播给其余网关节点；写入的应答照常回给发起的连接。
    #[tokio::test]
    async fn a_notification_settings_write_tells_the_users_other_connections() {
        let registry = Arc::new(ConversationSubscriptionRegistry::new());
        registry.join("t1", "inbox:alice", "conn-a");
        registry.join("t1", "inbox:alice", "conn-b");
        registry.join("t1", "inbox:bob", "conn-bob");
        let (service, push, broadcast) =
            service_answering(registry, notification_settings_written(6));
        let ctx = authenticated_ctx("conn-a", "alice", "t1");
        let cmd = SendDataCommand::new(
            "conn-a".to_string(),
            sync_request(SyncKind::UserNotificationSettings),
            0,
        );

        let reply = service.execute(&ctx, &cmd).await.expect("sync ok");
        assert_eq!(reply.as_deref(), Some(b"sync-reply".as_slice()));
        settle().await;

        let calls = push.calls.lock().expect("calls mutex poisoned");
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, ["conn-b"]);
        let (inbox, signal) = the_signal(&broadcast);
        assert_eq!(inbox, "inbox:alice");
        assert_eq!(signal.scope, SettingsScope::User);
        assert_eq!(signal.settings_version, 6);
        assert!(!signal.notify_all);

        let broadcasts = broadcast.calls.lock().expect("broadcast mutex poisoned");
        assert_eq!(broadcasts.len(), 1);
        assert_eq!(broadcasts[0].0, "inbox:alice");
        assert_eq!(broadcasts[0].1, calls[0].2);
    }

    /// 会话个人设置只在改了 notify_all 时发信号；只改置顶这类写入照旧不发。
    #[tokio::test]
    async fn a_conversation_settings_write_signals_only_a_notify_all_change() {
        let registry = Arc::new(ConversationSubscriptionRegistry::new());
        registry.join("t1", "inbox:alice", "conn-a");
        registry.join("t1", "inbox:alice", "conn-b");
        let (service, push, broadcast) =
            service_answering(registry, conversation_settings_written(9));
        let ctx = authenticated_ctx("conn-a", "alice", "t1");

        let pin_only = SendDataCommand::new(
            "conn-a".to_string(),
            sync_request(SyncKind::ConversationUserSettings {
                conversation_id: "2G1".to_string(),
                changes_notify_all: false,
            }),
            0,
        );
        service.execute(&ctx, &pin_only).await.expect("sync ok");
        settle().await;
        assert!(push.calls.lock().expect("calls mutex poisoned").is_empty());
        assert!(
            broadcast
                .calls
                .lock()
                .expect("broadcast mutex poisoned")
                .is_empty()
        );

        let notify_all = SendDataCommand::new(
            "conn-a".to_string(),
            sync_request(SyncKind::ConversationUserSettings {
                conversation_id: "2G1".to_string(),
                changes_notify_all: true,
            }),
            0,
        );
        service.execute(&ctx, &notify_all).await.expect("sync ok");
        settle().await;
        let calls = push.calls.lock().expect("calls mutex poisoned");
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].0, ["conn-b"]);
        let (inbox, signal) = the_signal(&broadcast);
        assert_eq!(inbox, "inbox:alice");
        assert_eq!(signal.scope, SettingsScope::Conversation("2G1".to_string()));
        assert_eq!(signal.settings_version, 9);
        assert!(signal.notify_all);
    }

    /// 只读设置不发信号。
    #[tokio::test]
    async fn reading_notification_settings_signals_nothing() {
        let registry = Arc::new(ConversationSubscriptionRegistry::new());
        registry.join("t1", "inbox:alice", "conn-b");
        let (service, push, broadcast) = service_answering(registry, None);
        let ctx = authenticated_ctx("conn-a", "alice", "t1");
        let cmd = SendDataCommand::new(
            "conn-a".to_string(),
            sync_request(SyncKind::GetUserNotificationSettings),
            0,
        );
        service.execute(&ctx, &cmd).await.expect("sync ok");
        settle().await;
        assert!(push.calls.lock().expect("calls mutex poisoned").is_empty());
        assert!(
            broadcast
                .calls
                .lock()
                .expect("broadcast mutex poisoned")
                .is_empty()
        );
    }

    /// 客户端不能往任何 用户收件箱发实时帧（自己的也不行）：收件箱上的帧只能来自服务端。
    #[tokio::test]
    async fn clients_cannot_put_realtime_frames_into_a_user_inbox() {
        let registry = Arc::new(ConversationSubscriptionRegistry::new());
        registry.join("t1", "inbox:bob", "conn-bob");
        registry.join("t1", "inbox:alice", "conn-a2");
        let (service, push, broadcast) = service_with(registry);
        let ctx = authenticated_ctx("conn-a", "alice", "t1");
        for inbox in ["inbox:bob", "inbox:alice"] {
            let forged = ClientPacket::RealtimeControl(RealtimeControl {
                conversation_id: Some(inbox.to_string()),
                kind: RealtimeKind::Opaque,
                raw: b"forged settings signal".to_vec(),
            });
            let cmd = SendDataCommand::new("conn-a".to_string(), forged, 0);
            service.execute(&ctx, &cmd).await.expect("ephemeral drop");
        }
        assert!(push.calls.lock().expect("calls mutex poisoned").is_empty());
        assert!(
            broadcast
                .calls
                .lock()
                .expect("broadcast mutex poisoned")
                .is_empty()
        );
    }

    #[test]
    fn a_signal_needs_the_matching_write_result() {
        let user = SettingsWritten::User { version: 3 };
        let conversation = SettingsWritten::Conversation {
            version: 3,
            notify_all: true,
        };
        assert_eq!(
            SettingsChanged::from_write(SettingsScope::User, &conversation),
            None,
            "a notification settings write answered with conversation settings"
        );
        assert_eq!(
            SettingsChanged::from_write(SettingsScope::Conversation("2G1".to_string()), &user),
            None,
            "a conversation settings write answered with notification settings"
        );
        assert_eq!(
            SettingsChanged::from_write(SettingsScope::User, &user),
            Some(SettingsChanged {
                scope: SettingsScope::User,
                settings_version: 3,
                notify_all: false,
            })
        );
    }
}
