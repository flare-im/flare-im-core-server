//! 推送领域服务
//!
//! 包含推送相关的核心业务逻辑，仅依赖 ConnectionQuery（读连接）与 IPushPort（写推送）。

use std::sync::Arc;

use flare_grpc_proto::access_gateway::PushOptions;
use flare_im_core_contracts::Ctx;
use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, Result};
use flare_proto::common::{
    CapabilityPacket, DataPacket, Event, EventEnvelope, EventEnvelopeDeliveryMode, Message,
    MessagePush, data_packet,
};
use futures::{StreamExt, stream};
use prost::Message as ProstMessage;
use tracing::{info, instrument};

use crate::domain::model::{ConnectionInfo, DomainPushResult};
use crate::domain::ports::{ConnectionQuery, ConversationParticipantSource, IPushPort};
use crate::domain::service::delivery_watch::{DeliveryItem, DeliveryWatch};

const USER_PUSH_FANOUT_CONCURRENCY: usize = 64;

/// 默认"已 bootstrap 会话"缓存容量上限。长跑网关会服务大量不同会话，无界缓存会缓慢泄漏 → 终致 OOM。
const DEFAULT_RESOLVED_CONVERSATIONS_CAPACITY: usize = 100_000;

/// 已确认成员快照的内存复用有效期，不是授权有效期。每次广播仍读取权威当前成员；
/// 只有内容与本次权威结果完全相同才复用 Arc，不能用 TTL 延迟撤权。
const DEFAULT_PARTICIPANTS_TTL: std::time::Duration = std::time::Duration::from_secs(10);
/// 大群已确认快照的内存复用有效期；仍须每次分页读取全部权威成员。
const DEFAULT_LARGE_GROUP_PARTICIPANTS_TTL: std::time::Duration =
    std::time::Duration::from_secs(60);

/// 大群快照内存复用的阈值，不允许跳过本次授权或按旧订阅广播。
const LARGE_GROUP_THRESHOLD: usize = 2_000;

fn env_secs(name: &str, default: std::time::Duration) -> std::time::Duration {
    std::env::var(name)
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .map(std::time::Duration::from_secs)
        .unwrap_or(default)
}

/// 有界的"已 bootstrap 会话"集合：FIFO 淘汰最旧条目，封顶内存。被淘汰的（冷）会话下次投递会**幂等重 bootstrap**
/// （`join` 幂等、`list_participants` 只读重取），故淘汰仅是极少的重做成本，不影响正确性。
/// 会话参与者快照（FIFO 有界），仅供与新权威结果完全相同时复用分配。
/// 不跳过成员 RPC，也不把曾经订阅过解释为现在有读取权限。
type ConversationCacheKey = (String, String);

struct ResolvedConversations {
    order: std::collections::VecDeque<ConversationCacheKey>,
    participants: std::collections::HashMap<
        ConversationCacheKey,
        (std::sync::Arc<Vec<String>>, std::time::Instant),
    >,
    capacity: usize,
}

impl ResolvedConversations {
    fn new(capacity: usize) -> Self {
        let capacity = capacity.max(1);
        Self {
            order: std::collections::VecDeque::with_capacity(capacity.min(1024)),
            participants: std::collections::HashMap::with_capacity(capacity.min(1024)),
            capacity,
        }
    }

    #[cfg(test)]
    fn get(&self, tenant_id: &str, conversation_id: &str) -> Option<std::sync::Arc<Vec<String>>> {
        self.participants
            .get(&(tenant_id.to_string(), conversation_id.to_string()))
            .map(|(participants, _)| participants.clone())
    }

    /// 仍在有效期内的名单；过期或没有则 `None`（调用方重新解析）。有效期按名单大小取。
    fn get_fresh(
        &self,
        tenant_id: &str,
        conversation_id: &str,
        now: std::time::Instant,
        ttl: std::time::Duration,
        large_group_ttl: std::time::Duration,
    ) -> Option<std::sync::Arc<Vec<String>>> {
        let (participants, resolved_at) = self
            .participants
            .get(&(tenant_id.to_string(), conversation_id.to_string()))?;
        let ttl = if participants.len() >= LARGE_GROUP_THRESHOLD {
            large_group_ttl
        } else {
            ttl
        };
        (now.saturating_duration_since(*resolved_at) < ttl).then(|| participants.clone())
    }

    fn insert(&mut self, tenant_id: String, conversation_id: String, participants: Vec<String>) {
        let key = (tenant_id, conversation_id);
        if !self.participants.contains_key(&key) {
            self.order.push_back(key.clone());
            while self.order.len() > self.capacity {
                if let Some(evicted) = self.order.pop_front() {
                    self.participants.remove(&evicted);
                }
            }
        }
        self.participants.insert(
            key,
            (std::sync::Arc::new(participants), std::time::Instant::now()),
        );
    }
}

/// 推送领域服务
pub struct PushDomainService {
    push_port: Arc<dyn IPushPort>,
    connection_query: Arc<dyn ConnectionQuery>,
    /// 会话级在线订阅注册表（统一读扩散地基）：会话 publish 命中本节点时扇给本节点订阅连接。
    conversation_subscriptions: Arc<super::ConversationSubscriptionRegistry>,
    /// 会话成员来源（生产是 Conversation 读池）：每次投递权威读取、订阅与权限收口。
    conversation_read: Arc<dyn ConversationParticipantSource>,
    /// 权威确认后的快照分配复用；不能代替每次成员读取。有界 FIFO，防长跑泄漏。
    resolved_conversations: std::sync::RwLock<ResolvedConversations>,
    /// 权威确认后快照的内存复用有效期（普通会话 / 大群），见 [`DEFAULT_PARTICIPANTS_TTL`]。
    participants_ttl: std::time::Duration,
    large_group_participants_ttl: std::time::Duration,
    /// 推送投递指标。这一组以前只有声明没有写入路径，见 record_push_result 的说明。
    metrics: Arc<flare_im_core_service_kit::metrics::AccessGatewayMetrics>,
    /// 送达确认跟踪：消息 / 事件帧写出之前先过它，决定哪些连接真的要写、哪些内容要等确认。
    delivery_watch: Arc<DeliveryWatch>,
}

pub struct EventEnvelopePushRequest<'a> {
    pub user_ids: &'a [String],
    pub events: Vec<Event>,
    pub options: &'a PushOptions,
    pub window_id: &'a str,
    pub conversation_id: &'a str,
    pub max_conversation_seq: u64,
    pub delivery_mode: i32,
    pub inline_events_truncated: bool,
}

impl PushDomainService {
    pub fn new(
        push_port: Arc<dyn IPushPort>,
        connection_query: Arc<dyn ConnectionQuery>,
        conversation_subscriptions: Arc<super::ConversationSubscriptionRegistry>,
        conversation_read: Arc<dyn ConversationParticipantSource>,
        metrics: Arc<flare_im_core_service_kit::metrics::AccessGatewayMetrics>,
        delivery_watch: Arc<DeliveryWatch>,
    ) -> Self {
        Self {
            push_port,
            connection_query,
            conversation_subscriptions,
            conversation_read,
            metrics,
            delivery_watch,
            participants_ttl: env_secs(
                "FLARE_CORE_ACCESS_GATEWAY_PARTICIPANTS_TTL_SECS",
                DEFAULT_PARTICIPANTS_TTL,
            ),
            large_group_participants_ttl: env_secs(
                "FLARE_CORE_ACCESS_GATEWAY_LARGE_GROUP_PARTICIPANTS_TTL_SECS",
                DEFAULT_LARGE_GROUP_PARTICIPANTS_TTL,
            ),
            resolved_conversations: std::sync::RwLock::new(ResolvedConversations::new(
                std::env::var("FLARE_CORE_ACCESS_GATEWAY_RESOLVED_CONVERSATIONS_CAPACITY")
                    .ok()
                    .and_then(|v| v.parse::<usize>().ok())
                    .unwrap_or(DEFAULT_RESOLVED_CONVERSATIONS_CAPACITY),
            )),
        }
    }

    /// 覆盖快照内存复用有效期；无论该值多大都不延长成员授权。
    pub fn with_participants_ttl(
        mut self,
        ttl: std::time::Duration,
        large_group_ttl: std::time::Duration,
    ) -> Self {
        self.participants_ttl = ttl;
        self.large_group_participants_ttl = large_group_ttl;
        self
    }

    /// 每次成员制广播读取权威当前成员，返回本次允许的本节点连接集合。
    /// 成员和连接查询失败必须阻止投递；订阅和缓存均不能充当授权源。
    ///
    /// 当前没有可靠的跨节点成员撤权 barrier，因此必须付出每次成员读取及有界连接查询的成本。
    /// 这封闭了撤权已提交但 TTL 未到的窗口，不声称查询期间的并发撤权已全局线性化。
    async fn ensure_conversation_members_subscribed(
        &self,
        tx: &Ctx,
        tenant_id: &str,
        conversation_id: &str,
    ) -> Result<Option<std::collections::HashSet<String>>> {
        // 用户收件箱不是真实会话、没有成员行：订阅在连接建立时就做了，查成员必然 NOT_FOUND。
        if flare_im_core_contracts::constants::user_inbox::is_user_inbox_conversation_id(
            conversation_id,
        ) {
            return Ok(None);
        }
        let current = self
            .conversation_read
            .list_participants(tx, conversation_id)
            .await?;
        let cached = self.resolved_conversations.read().ok().and_then(|cache| {
            cache.get_fresh(
                tenant_id,
                conversation_id,
                std::time::Instant::now(),
                self.participants_ttl,
                self.large_group_participants_ttl,
            )
        });
        let participants = match cached {
            Some(participants) if participants.as_ref() == &current => participants,
            _ => {
                let participants = std::sync::Arc::new(current);
                if let Ok(mut cache) = self.resolved_conversations.write() {
                    cache.insert(
                        tenant_id.to_string(),
                        conversation_id.to_string(),
                        participants.as_ref().clone(),
                    );
                }
                participants
            }
        };
        const SUBSCRIBE_LOOKUP_CONCURRENCY: usize = 64;
        // 按固定大小分块、块内 join_all 并发，块间串行。
        //
        // 没用 `buffer_unordered`：这个函数被 gRPC handler 间接持有，
        // 闭包同时借用 `&self` 与 `conversation_id` 时编译器推不出足够通用的
        // 高阶生命周期（"implementation of FnOnce is not general enough"）。
        // 分块写法等价、且并发上限一样明确，就不为了写法优雅去跟生命周期缠。
        //
        // 上限而非无界：大群下无界并发会瞬间铺开上万个任务，
        // 调度开销反而吃掉收益——那是「看起来更快」的陷阱。
        let query = &self.connection_query;
        // 对账基线取在查询之前：查询期间才建立的连接（eager 订阅刚 join）不在基线里，不会被误摘。
        let subscribed_before: std::collections::HashSet<String> = self
            .conversation_subscriptions
            .local_subscribers(tenant_id, conversation_id)
            .into_iter()
            .collect();
        let mut member_connections = std::collections::HashSet::new();
        for chunk in participants.chunks(SUBSCRIBE_LOOKUP_CONCURRENCY) {
            let looked_up = futures::future::join_all(
                chunk
                    .iter()
                    .map(|user_id| query.list_user_connection_ids(tx, user_id)),
            )
            .await;
            for connection_ids in looked_up {
                member_connections.extend(connection_ids?);
            }
        }
        for connection_id in &member_connections {
            self.conversation_subscriptions
                .join(tenant_id, conversation_id, connection_id);
        }
        // 订阅里不属于任何在册成员的连接：这个人已经被移出 / 退出了，不能再实时收到这个会话。
        // 权威空名单同样摘除。任何查询失败早已返回，不允许带旧名单继续推送。
        let mut left_total = 0usize;
        for connection_id in subscribed_before.difference(&member_connections) {
            self.conversation_subscriptions
                .leave(tenant_id, conversation_id, connection_id);
            left_total += 1;
        }
        // 这条日志是排查「消息发出去了但某人收不到」的第一落点：
        // participants 是该会话的成员数，joined 是本节点为他们补上的订阅数。
        // joined=0 而 participants>0 有两种解释——成员都在别的网关节点，
        // 或者成员确实全部离线；配合后面那条「跳过投递 / 投递完成」就能定位。
        tracing::debug!(
            conversation_id = %conversation_id,
            participants = participants.len(),
            joined = member_connections.len(),
            left = left_total,
            "push: 会话成员订阅补齐"
        );
        if left_total > 0 {
            // 摘掉的是「已不在会话里」的成员连接，属于权限收口，要能在 info 级别看到。
            tracing::info!(
                conversation_id = %conversation_id,
                left = left_total,
                "push: 摘除已不在会话里的成员连接"
            );
        }
        Ok(Some(member_connections))
    }

    /// 取该会话在本节点仍然存在的订阅连接，顺带把已消失的从订阅表摘掉，返回 `(存活, 摘除数)`。
    ///
    /// 订阅表只增不减是个陷阱：连接断开时 `handle_disconnect` 会清一次，但连接表要等心跳
    /// 回收（分钟级）才摘条目，这期间任何一次投递都会经
    /// `ensure_conversation_members_subscribed` 把这条**已死**的连接重新 join 回来——
    /// 而它的断开事件已经过去了，再没有任何东西会移除它。于是每跑一个客户端就永久留一个
    /// 幽灵：每条消息都要为它白扇一次，而 push 层对解析不到的连接既不计成功也不计失败，
    /// `subscribers - delivered - failed` 的差额就是这些幽灵，日志上看不出来。
    async fn live_subscribers(
        &self,
        tenant_id: &str,
        conversation_id: &str,
    ) -> (Vec<String>, usize) {
        let subscribed = self
            .conversation_subscriptions
            .local_subscribers(tenant_id, conversation_id);
        let mut live = Vec::with_capacity(subscribed.len());
        let mut pruned = 0usize;
        for connection_id in subscribed {
            if self
                .connection_query
                .connection_exists(&connection_id)
                .await
            {
                live.push(connection_id);
            } else {
                self.conversation_subscriptions
                    .leave(tenant_id, conversation_id, &connection_id);
                pruned += 1;
            }
        }
        if pruned > 0 {
            tracing::debug!(
                conversation_id = %conversation_id,
                pruned,
                remaining = live.len(),
                "push: 摘除已消失连接的会话订阅"
            );
        }
        (live, pruned)
    }

    /// 统一读扩散投递：把已编码载荷扇给**本节点**订阅该会话的在线连接。
    /// 每次成员制广播需 O(群成员数) 的权威分页读取与有界连接查询，随后按本节点在线连接扇出。
    /// 没有获授权的本地在线连接时返回 (0,0)；不能因旧订阅为空或 TTL 未到而跳过授权。
    /// 跨节点由"会话 publish 命中所有有订阅者的节点"达成（上层 MQ 主题广播，F2 接入）。
    ///
    /// `watch` 是这一帧里需要送达确认的内容（没有就传空）：逐连接登记后再写出，帧本身不因
    /// 连接而异，仍然只编码一次。托管中的连接不在写出之列，也不计入成功或失败。
    pub async fn deliver_to_conversation(
        &self,
        tx: &Ctx,
        conversation_id: &str,
        payload_type: i32,
        payload: &[u8],
        watch: &[DeliveryItem],
    ) -> Result<(i32, i32)> {
        let tenant_id = tx
            .tenant_id()
            .filter(|tenant| {
                flare_im_core_contracts::domain::tenant::is_valid_tenant_id(tenant)
                    && flare_im_core_contracts::utils::normalize_tenant_id(tenant) == *tenant
            })
            .ok_or_else(|| {
                ErrorBuilder::new(
                    ErrorCode::PermissionDenied,
                    "canonical tenant required for conversation delivery",
                )
                .build_error()
            })?;
        let authorized = self
            .ensure_conversation_members_subscribed(tx, tenant_id, conversation_id)
            .await?;
        let (mut connection_ids, pruned) = self.live_subscribers(tenant_id, conversation_id).await;
        if let Some(authorized) = authorized {
            // A late eager-subscribe may join after reconciliation. It cannot widen this send's
            // authority: only this lookup's authorized connections may receive the payload.
            connection_ids.retain(|connection_id| authorized.contains(connection_id));
        }
        if connection_ids.is_empty() {
            // 本节点没有订阅该会话的在线连接。这不是错误（成员可能在别的网关节点，
            // 或全部离线），但**必须可见**：投递计数为 0 时要能一眼分清
            // "没有订阅者"和"发出去了但全失败"，否则排查只能靠猜。
            tracing::info!(
                conversation_id = %conversation_id,
                "push: 本节点无该会话的在线订阅者，跳过投递"
            );
            self.metrics.record_push_result(tenant_id, 0, 0);
            return Ok((0, 0));
        }
        // 写出之前先登记待确认的内容：托管中的连接被摘出（可提示的内容直接交接给推送通道），
        // 其余连接把可提示的内容记下等客户端确认。
        self.delivery_watch.admit(&mut connection_ids, watch);
        if connection_ids.is_empty() {
            tracing::debug!(
                conversation_id = %conversation_id,
                "push: 本节点订阅该会话的连接都已托管给推送通道，跳过写出"
            );
            self.metrics.record_push_result(tenant_id, 0, 0);
            return Ok((0, 0));
        }
        // 埋点必须在**这里**：统一读扩散上线后，实时投递走的是会话级订阅广播，
        // 而不是按用户查在线连接的 push_encoded_payload_to_user。
        // 先把埋点加在后者身上，指标一直是空的——代码在、路径不通。
        let started = std::time::Instant::now();
        let result = self
            .push_port
            .push_payload_to_connections(tx, &connection_ids, payload_type, payload.to_vec())
            .await;
        if let Ok((ok, fail)) = &result {
            self.metrics.record_push_result(tenant_id, *ok, *fail);
            self.metrics
                .observe_push_latency(tenant_id, started.elapsed().as_secs_f64());
            tracing::info!(
                conversation_id = %conversation_id,
                subscribers = connection_ids.len(),
                pruned,
                delivered = *ok,
                failed = *fail,
                elapsed_ms = started.elapsed().as_millis(),
                "push: 会话级投递完成"
            );
        }
        result
    }

    /// 统一读扩散投递业务消息：编码 `MessagePush`（与 [`Self::push_message_push_to_users`] 一致）→
    /// 扇给本节点订阅该会话的在线连接。返回 (成功连接数, 失败连接数)；无本地订阅者返回 (0,0)。
    pub async fn push_message_to_conversation(
        &self,
        tx: &Ctx,
        conversation_id: &str,
        messages: Vec<Message>,
    ) -> Result<(i32, i32)> {
        let watch = DeliveryItem::from_messages(&messages);
        let push = MessagePush {
            messages,
            notifications: vec![],
        };
        let mut payload = Vec::new();
        push.encode(&mut payload).map_err(|e| {
            ErrorBuilder::new(ErrorCode::InternalError, "encode MessagePush failed")
                .details(e.to_string())
                .build_error()
        })?;
        self.deliver_to_conversation(
            tx,
            conversation_id,
            flare_im_transport::common::protocol::payload_command::Type::Message as i32,
            &payload,
            &watch,
        )
        .await
    }

    /// 统一读扩散投递领域事件批：编码 `EventEnvelope`（与 [`Self::push_event_envelope_to_users`] 一致）→
    /// 扇给本节点订阅该会话的在线连接。群消息主路径（消息经 EventEnvelope 下行）。
    /// 返回 (成功连接数, 失败连接数)；无本地订阅者返回 (0,0)。
    #[allow(clippy::too_many_arguments)]
    pub async fn deliver_event_envelope_to_conversation(
        &self,
        tx: &Ctx,
        conversation_id: &str,
        events: Vec<Event>,
        window_id: &str,
        max_conversation_seq: u64,
        delivery_mode: i32,
        inline_events_truncated: bool,
    ) -> Result<(i32, i32)> {
        let envelope = Self::build_event_envelope(
            events,
            window_id,
            conversation_id,
            max_conversation_seq,
            delivery_mode,
            inline_events_truncated,
        )?;
        let watch = DeliveryItem::from_envelope(&envelope);
        let mut payload = Vec::new();
        envelope.encode(&mut payload).map_err(|e| {
            ErrorBuilder::new(ErrorCode::InternalError, "encode EventEnvelope failed")
                .details(e.to_string())
                .build_error()
        })?;
        self.deliver_to_conversation(
            tx,
            conversation_id,
            flare_im_transport::common::protocol::payload_command::Type::Message as i32,
            &payload,
            &watch,
        )
        .await
    }

    fn build_event_envelope(
        events: Vec<Event>,
        window_id: &str,
        conversation_id_hint: &str,
        max_conversation_seq_hint: u64,
        delivery_mode_hint: i32,
        inline_events_truncated: bool,
    ) -> Result<EventEnvelope> {
        let conversation_id = events
            .first()
            .map(|event| event.conversation_id.trim().to_string())
            .filter(|id| !id.is_empty())
            .or_else(|| {
                let trimmed = conversation_id_hint.trim();
                (!trimmed.is_empty()).then(|| trimmed.to_string())
            })
            .ok_or_else(|| {
                ErrorBuilder::new(
                    ErrorCode::InvalidParameter,
                    "EventEnvelope: conversation_id is empty",
                )
                .build_error()
            })?;
        if conversation_id.is_empty() {
            return Err(ErrorBuilder::new(
                ErrorCode::InvalidParameter,
                "EventEnvelope: conversation_id is empty",
            )
            .build_error());
        }
        if events
            .iter()
            .any(|event| event.conversation_id.trim() != conversation_id)
        {
            return Err(ErrorBuilder::new(
                ErrorCode::InvalidParameter,
                "EventEnvelope: mixed conversation_id values are not supported",
            )
            .build_error());
        }

        let min_conversation_seq = events.iter().map(|e| e.conversation_seq).min().unwrap_or(0);
        let max_conversation_seq = events
            .iter()
            .map(|e| e.conversation_seq)
            .max()
            .unwrap_or(0)
            .max(max_conversation_seq_hint);
        if events.is_empty() && max_conversation_seq == 0 {
            return Err(ErrorBuilder::new(
                ErrorCode::InvalidParameter,
                "EventEnvelope: pure ping requires max_conversation_seq",
            )
            .build_error());
        }
        let delivery_mode =
            Self::resolve_event_envelope_delivery_mode(delivery_mode_hint, events.is_empty())?;
        Ok(EventEnvelope {
            events,
            max_conversation_seq,
            has_more: false,
            next_cursor: if max_conversation_seq > 0 {
                format!("evt:{max_conversation_seq}")
            } else {
                String::new()
            },
            window_id: window_id.to_string(),
            delivery_mode,
            conversation_id,
            min_conversation_seq,
            inline_events_truncated,
            attributes: Default::default(),
        })
    }

    fn resolve_event_envelope_delivery_mode(delivery_mode: i32, events_empty: bool) -> Result<i32> {
        let mode = EventEnvelopeDeliveryMode::try_from(delivery_mode)
            .unwrap_or(EventEnvelopeDeliveryMode::Unspecified);
        let resolved = match mode {
            EventEnvelopeDeliveryMode::Unspecified if events_empty => {
                EventEnvelopeDeliveryMode::Ping
            }
            EventEnvelopeDeliveryMode::Unspecified => EventEnvelopeDeliveryMode::PingWithInline,
            other => other,
        };
        if events_empty && resolved != EventEnvelopeDeliveryMode::Ping {
            return Err(ErrorBuilder::new(
                ErrorCode::InvalidParameter,
                "EventEnvelope: pure ping must use PING delivery mode",
            )
            .build_error());
        }
        Ok(resolved as i32)
    }

    /// 检查用户是否在线
    ///
    /// Gateway 直接查询本地连接状态，不维护缓存
    /// 在线状态由 Signaling Online 服务统一管理
    #[instrument(skip(self, tx), fields(user_id = %user_id))]
    pub async fn check_user_online(&self, tx: &Ctx, user_id: &str) -> Result<bool> {
        // 直接查询本地连接状态
        let connections = self
            .connection_query
            .query_user_connections(tx, user_id)
            .await?;

        Ok(!connections.is_empty())
    }

    /// 过滤连接（根据设备ID和平台）
    pub fn filter_connections(
        &self,
        _tx: &Ctx,
        connections: &[ConnectionInfo],
        options: &PushOptions,
    ) -> Vec<ConnectionInfo> {
        connections
            .iter()
            .filter(|conn| {
                if !options.device_ids.is_empty() && !options.device_ids.contains(&conn.device_id) {
                    return false;
                }
                let platform = conn.platform.as_deref().unwrap_or("");
                if !options.platforms.is_empty() && !options.platforms.iter().any(|p| p == platform)
                {
                    return false;
                }
                true
            })
            .cloned()
            .collect()
    }

    /// 推送消息到连接（委托仓储按 connection_id 批量推送）
    #[instrument(skip(self, tx, message_bytes), fields(user_id = %user_id, connection_count = connections.len()))]
    pub async fn push_to_connections(
        &self,
        tx: &Ctx,
        user_id: &str,
        connections: &[ConnectionInfo],
        message_bytes: &[u8],
    ) -> Result<(i32, i32)> {
        let connection_ids: Vec<String> = connections
            .iter()
            .map(|c| c.connection_id.clone())
            .collect();
        let payload_type =
            flare_im_transport::common::protocol::payload_command::Type::Message as i32;
        self.push_port
            .push_payload_to_connections(tx, &connection_ids, payload_type, message_bytes.to_vec())
            .await
    }

    /// 向**单连接**下行已编码载荷（gRPC/领域编排共用，统一走 [`IPushPort`]）
    #[instrument(skip(self, tx, payload), fields(connection_id = %connection_id, payload_type = %payload_type))]
    pub async fn deliver_payload_to_connection(
        &self,
        tx: &Ctx,
        connection_id: &str,
        payload_type: i32,
        payload: Vec<u8>,
    ) -> Result<()> {
        self.push_port
            .push_payload_to_connection(tx, connection_id, payload_type, payload)
            .await
    }

    /// 按 Payload 类型推送字节到指定连接列表（2=Event 3=Ack 4=Data）
    #[instrument(skip(self, tx, payload_bytes), fields(user_id = %user_id, payload_type = %payload_type))]
    pub async fn push_payload_to_connections(
        &self,
        tx: &Ctx,
        user_id: &str,
        connections: &[ConnectionInfo],
        payload_type: i32,
        payload_bytes: &[u8],
    ) -> Result<(i32, i32)> {
        let _ = user_id;
        let connection_ids: Vec<String> = connections
            .iter()
            .map(|c| c.connection_id.clone())
            .collect();
        self.push_port
            .push_payload_to_connections(tx, &connection_ids, payload_type, payload_bytes.to_vec())
            .await
    }

    /// 获取用户连接并过滤
    #[instrument(skip(self, tx), fields(user_id = %user_id))]
    pub async fn get_filtered_connections(
        &self,
        tx: &Ctx,
        user_id: &str,
        options: &PushOptions,
    ) -> Result<Vec<ConnectionInfo>> {
        let connections = self
            .connection_query
            .query_user_connections(tx, user_id)
            .await?;

        Ok(self.filter_connections(tx, &connections, options))
    }

    /// `watch` 只在载荷是消息 / 事件帧时给出（`Some`，内容是其中需要送达确认的条目）；
    /// ACK 这类帧传 `None`，不过送达确认跟踪。
    #[allow(clippy::too_many_arguments)]
    async fn push_encoded_payload_to_user(
        &self,
        tx: &Ctx,
        user_id: String,
        options: &PushOptions,
        payload: Arc<Vec<u8>>,
        payload_type: i32,
        log_kind: &'static str,
        watch: Option<Arc<Vec<DeliveryItem>>>,
    ) -> Result<(String, i32, i32, i32)> {
        let started = std::time::Instant::now();
        // 连接上下文的租户在认证时已绑定；缺租户即拒绝，不按租户 "0" 查连接、记指标（W12-T）。
        // 与推送端口的 `target_user` 同一判定，在查连接之前就拒绝。
        let tenant_id = tx
            .tenant_id()
            .filter(|tenant_id| !tenant_id.trim().is_empty())
            .map(str::to_string)
            .ok_or_else(|| {
                ErrorBuilder::new(
                    ErrorCode::PermissionDenied,
                    "tenant required to push to a user",
                )
                .build_error()
            })?;
        let connections = self.get_filtered_connections(tx, &user_id, options).await?;
        if connections.is_empty() {
            info!(user_id = %user_id, "push: user has no matching online connection");
            return Ok((user_id, 0, 0, 1));
        }
        let mut connection_ids: Vec<String> = connections
            .into_iter()
            .map(|connection| connection.connection_id)
            .collect();
        if let Some(watch) = watch.as_deref() {
            // 与会话级投递相同：先登记待确认的内容再写出，托管中的连接不写。
            self.delivery_watch.admit(&mut connection_ids, watch);
            if connection_ids.is_empty() {
                // 这个用户在本节点的设备都已托管：提示已经交接给推送通道，不算离线待投。
                tracing::debug!(
                    user_id = %user_id,
                    kind = log_kind,
                    "push: every matching connection is parked, nothing written"
                );
                return Ok((user_id, 0, 0, 0));
            }
        }
        let (ok, fail) = self
            .push_port
            .push_payload_to_connections(tx, &connection_ids, payload_type, payload.to_vec())
            .await?;
        self.metrics.record_push_result(&tenant_id, ok, fail);
        self.metrics
            .observe_push_latency(&tenant_id, started.elapsed().as_secs_f64());
        info!(
            user_id = %user_id,
            pushed = ok,
            failed = fail,
            kind = log_kind,
            "push: encoded payload delivered"
        );
        Ok((user_id, ok, fail, 0))
    }

    #[allow(clippy::too_many_arguments)]
    async fn push_encoded_payload_to_users(
        &self,
        tx: &Ctx,
        user_ids: &[String],
        options: &PushOptions,
        payload: Vec<u8>,
        payload_type: i32,
        log_kind: &'static str,
        watch: Option<Vec<DeliveryItem>>,
    ) -> Result<Vec<(String, i32, i32, i32)>> {
        let payload = Arc::new(payload);
        let watch = watch.map(Arc::new);
        let results = stream::iter(user_ids.iter().cloned().enumerate())
            .map(|(index, user_id)| {
                let payload = Arc::clone(&payload);
                let watch = watch.clone();
                async move {
                    self.push_encoded_payload_to_user(
                        tx,
                        user_id,
                        options,
                        payload,
                        payload_type,
                        log_kind,
                        watch,
                    )
                    .await
                    .map(|row| (index, row))
                }
            })
            .buffer_unordered(USER_PUSH_FANOUT_CONCURRENCY)
            .collect::<Vec<_>>()
            .await;

        let mut ordered = Vec::with_capacity(results.len());
        for result in results {
            ordered.push(result?);
        }
        ordered.sort_by_key(|(index, _)| *index);
        Ok(ordered.into_iter().map(|(_, row)| row).collect())
    }

    /// 将业务消息下行给多个用户：载荷为 `MessagePush` 编码字节（与客户端 `chatroom_client` / SDK 解码一致）。
    ///
    /// 返回 `(user_id, pushed_device_count, failed_count, offline_pending_count)` 按用户一行。
    #[instrument(skip(self, tx, messages), fields(user_count = user_ids.len(), message_count = messages.len()))]
    pub async fn push_message_push_to_users(
        &self,
        tx: &Ctx,
        user_ids: &[String],
        messages: Vec<Message>,
        options: &PushOptions,
    ) -> Result<Vec<(String, i32, i32, i32)>> {
        let watch = DeliveryItem::from_messages(&messages);
        let push = MessagePush {
            messages,
            notifications: vec![],
        };
        let mut payload = Vec::new();
        push.encode(&mut payload).map_err(|e| {
            ErrorBuilder::new(ErrorCode::InternalError, "encode MessagePush failed")
                .details(e.to_string())
                .build_error()
        })?;

        self.push_encoded_payload_to_users(
            tx,
            user_ids,
            options,
            payload,
            flare_im_transport::common::protocol::payload_command::Type::Message as i32,
            "message",
            Some(watch),
        )
        .await
    }

    /// 将领域事件批下行给多个用户：载荷为 `EventEnvelope` 编码字节（与客户端 SDK `ProtobufCodec::decode_server` 一致，走 `PayloadCommand::Message` 内层解码）。
    ///
    /// 返回 `(user_id, pushed_device_count, failed_count, offline_pending_count)` 与 [`Self::push_message_push_to_users`] 对齐。
    #[instrument(skip(self, tx, request), fields(user_count = request.user_ids.len(), event_count = request.events.len()))]
    pub async fn push_event_envelope_to_users(
        &self,
        tx: &Ctx,
        request: EventEnvelopePushRequest<'_>,
    ) -> Result<Vec<(String, i32, i32, i32)>> {
        let envelope = Self::build_event_envelope(
            request.events,
            request.window_id,
            request.conversation_id,
            request.max_conversation_seq,
            request.delivery_mode,
            request.inline_events_truncated,
        )?;
        let watch = DeliveryItem::from_envelope(&envelope);
        let mut payload = Vec::new();
        envelope.encode(&mut payload).map_err(|e| {
            ErrorBuilder::new(ErrorCode::InternalError, "encode EventEnvelope failed")
                .details(e.to_string())
                .build_error()
        })?;

        self.push_encoded_payload_to_users(
            tx,
            request.user_ids,
            request.options,
            payload,
            flare_im_transport::common::protocol::payload_command::Type::Message as i32,
            "event_envelope",
            Some(watch),
        )
        .await
    }

    /// A plugin realtime packet as `DataPacket.capability` to every connection of each user on
    /// this node, in the context's tenant. A user without a connection here is skipped quietly:
    /// the packet is broadcast to every node and most hold none of the recipients.
    ///
    /// Returns `(user_id, delivered_connection_count, failed_connection_count)` per user.
    #[instrument(skip(self, tx, packet), fields(user_count = user_ids.len(), capability_id = %packet.capability_id))]
    pub async fn push_capability_to_users(
        &self,
        tx: &Ctx,
        user_ids: &[String],
        packet: CapabilityPacket,
        options: &PushOptions,
    ) -> Result<Vec<(String, i32, i32)>> {
        let tenant_id = tx
            .tenant_id()
            .filter(|tenant_id| !tenant_id.trim().is_empty())
            .map(str::to_string)
            .ok_or_else(|| {
                ErrorBuilder::new(
                    ErrorCode::PermissionDenied,
                    "tenant required to push to a user",
                )
                .build_error()
            })?;
        let payload = Arc::new(
            DataPacket {
                payload: Some(data_packet::Payload::Capability(packet)),
            }
            .encode_to_vec(),
        );
        let payload_type = flare_im_transport::common::protocol::payload_command::Type::Data as i32;
        let results = stream::iter(user_ids.iter().cloned())
            .map(|user_id| {
                let payload = Arc::clone(&payload);
                async move {
                    let connections = self.get_filtered_connections(tx, &user_id, options).await?;
                    if connections.is_empty() {
                        return Ok((user_id, 0, 0));
                    }
                    let (ok, fail) = self
                        .push_payload_to_connections(
                            tx,
                            &user_id,
                            &connections,
                            payload_type,
                            payload.as_slice(),
                        )
                        .await?;
                    Ok::<_, flare_im_server_runtime::error::FlareError>((user_id, ok, fail))
                }
            })
            .buffer_unordered(USER_PUSH_FANOUT_CONCURRENCY)
            .collect::<Vec<_>>()
            .await;
        let mut rows = Vec::with_capacity(results.len());
        for result in results {
            rows.push(result?);
        }
        let (ok, fail) = rows
            .iter()
            .fold((0, 0), |(ok, fail), (_, o, f)| (ok + o, fail + f));
        if ok + fail > 0 {
            self.metrics.record_push_result(&tenant_id, ok, fail);
        }
        Ok(rows)
    }

    /// 推送 ACK 字节给用户（payload 为 common::Ack encode_to_vec）
    #[instrument(skip(self, tx, ack_payload), fields(user_id = %user_id))]
    pub async fn push_ack_to_user(
        &self,
        tx: &Ctx,
        user_id: &str,
        ack_payload: Vec<u8>,
    ) -> Result<()> {
        let payload_type = flare_im_transport::common::protocol::payload_command::Type::Ack as i32;
        self.push_port
            .push_payload_to_user(tx, user_id, payload_type, ack_payload)
            .await
    }

    /// 推送 ACK 字节给多个用户，按设备过滤并返回每个用户的下发结果。
    #[instrument(skip(self, tx, ack_payload), fields(user_count = user_ids.len()))]
    pub async fn push_ack_to_users(
        &self,
        tx: &Ctx,
        user_ids: &[String],
        ack_payload: Vec<u8>,
        options: &PushOptions,
    ) -> Result<Vec<(String, i32, i32, i32)>> {
        self.push_encoded_payload_to_users(
            tx,
            user_ids,
            options,
            ack_payload,
            flare_im_transport::common::protocol::payload_command::Type::Ack as i32,
            "ack",
            None,
        )
        .await
    }

    /// 构建推送结果
    pub fn build_push_result(
        _tx: &Ctx,
        user_id: String,
        success_count: i32,
        failure_count: i32,
    ) -> DomainPushResult {
        DomainPushResult {
            user_id,
            success_count,
            failure_count,
            error_message: if failure_count > 0 {
                format!("Failed to push to {} connections", failure_count)
            } else {
                String::new()
            },
        }
    }

    /// 查询用户连接列表（供 GetUserConnections 使用）：按平台过滤并限制条数
    #[instrument(skip(self, _tx), fields(user_id = %user_id))]
    pub async fn list_user_connections(
        &self,
        _tx: &Ctx,
        user_id: &str,
        platforms: &[String],
        limit: i32,
    ) -> Result<Vec<ConnectionInfo>> {
        let connections = self
            .connection_query
            .list_user_connections(_tx, user_id)
            .await?;
        let limit = limit.clamp(0, 500) as usize;
        let filtered: Vec<ConnectionInfo> = if platforms.is_empty() {
            connections
        } else {
            connections
                .into_iter()
                .filter(|c| {
                    c.platform
                        .as_ref()
                        .map(|p| platforms.iter().any(|f| f == p))
                        .unwrap_or(false)
                })
                .collect()
        };
        Ok(filtered.into_iter().take(limit).collect())
    }
}

#[cfg(test)]
mod tests;
