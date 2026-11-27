//! 无接收者的会话 ping 在窗口内合并，避免同一会话的连续变更逐条扇出。

use super::*;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct ConversationPingCoalesceKey {
    pub(super) tenant_id: String,
    pub(super) conversation_id: String,
}

impl ConversationPingCoalesceKey {
    pub(super) fn new(tenant_id: impl Into<String>, conversation_id: impl Into<String>) -> Self {
        Self {
            tenant_id: tenant_id.into(),
            conversation_id: conversation_id.into(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ConversationPingCoalesceDecision {
    SendNow,
    ScheduleAfter(Duration),
    Suppressed,
}

pub(super) struct ConversationPingCoalescer {
    pub(super) window: Duration,
    /// 空闲条目的清理间隔。取窗口的 10 倍并兜底 30s：清理本身要遍历整张表，
    /// 每次 observe 都扫会把 O(1) 变成 O(n)。
    pub(super) sweep_interval: Duration,
    pub(super) state: AsyncMutex<ConversationPingCoalesceState>,
}

/// 合流状态：条目表 + 上次清理时刻。
///
/// 两者必须在同一把锁下，否则清理与 observe 之间会出现窗口，让刚写入的
/// pending 被当成空闲条目清掉。
pub(super) struct ConversationPingCoalesceState {
    pub(super) entries: HashMap<ConversationPingCoalesceKey, ConversationPingCoalesceEntry>,
    pub(super) last_sweep: Instant,
}

pub(super) struct ConversationPingCoalesceEntry {
    pub(super) last_sent: Instant,
    pub(super) scheduled: bool,
    pub(super) pending: Option<access_gateway::PushEventRequest>,
}

impl ConversationPingCoalesceEntry {
    /// 条目是否已经和"不存在"等价。
    ///
    /// observe 对缺失的键返回 SendNow；对 elapsed >= window 且没有挂起 ping 的
    /// 条目同样返回 SendNow。两者决策完全一致，所以这种条目可以安全丢弃——
    /// 清理不会改变任何行为，只是不再无限占着内存。
    pub(super) fn is_idle(&self, now: Instant, window: Duration) -> bool {
        !self.scheduled && self.pending.is_none() && now.duration_since(self.last_sent) >= window
    }
}

impl ConversationPingCoalescer {
    pub(super) fn new(window: Duration) -> Self {
        Self {
            window,
            sweep_interval: (window * 10).max(Duration::from_secs(30)),
            state: AsyncMutex::new(ConversationPingCoalesceState {
                entries: HashMap::new(),
                last_sweep: Instant::now(),
            }),
        }
    }

    pub(super) async fn observe(
        &self,
        key: ConversationPingCoalesceKey,
        pending: access_gateway::PushEventRequest,
    ) -> ConversationPingCoalesceDecision {
        if self.window.is_zero() {
            return ConversationPingCoalesceDecision::SendNow;
        }

        let now = Instant::now();
        let mut state = self.state.lock().await;

        // 摊销清理：条目只增不减的话，每个出现过的会话都会永久占一条，
        // 进程活多久就涨多久。空闲条目与缺失键决策相同，丢掉不改变行为。
        if now.duration_since(state.last_sweep) >= self.sweep_interval {
            let window = self.window;
            state.entries.retain(|_, entry| !entry.is_idle(now, window));
            state.last_sweep = now;
        }

        let Some(entry) = state.entries.get_mut(&key) else {
            state.entries.insert(
                key,
                ConversationPingCoalesceEntry {
                    last_sent: now,
                    scheduled: false,
                    pending: None,
                },
            );
            return ConversationPingCoalesceDecision::SendNow;
        };

        let elapsed = now.duration_since(entry.last_sent);
        if elapsed >= self.window {
            entry.last_sent = now;
            entry.scheduled = false;
            entry.pending = None;
            return ConversationPingCoalesceDecision::SendNow;
        }

        entry.pending = Some(match entry.pending.take() {
            Some(existing) => merge_pending_conversation_ping(existing, pending),
            None => pending,
        });
        if entry.scheduled {
            ConversationPingCoalesceDecision::Suppressed
        } else {
            entry.scheduled = true;
            ConversationPingCoalesceDecision::ScheduleAfter(self.window - elapsed)
        }
    }

    pub(super) async fn take_pending(
        &self,
        key: &ConversationPingCoalesceKey,
    ) -> Option<access_gateway::PushEventRequest> {
        let mut state = self.state.lock().await;
        let entry = state.entries.get_mut(key)?;
        entry.scheduled = false;
        let pending = entry.pending.take();
        if pending.is_some() {
            entry.last_sent = Instant::now();
        }
        pending
    }
}

pub(super) fn pending_conversation_ping_request(
    req: &access_gateway::PushEventRequest,
    conversation_id: &str,
    max_conversation_seq: u64,
) -> access_gateway::PushEventRequest {
    let mut pending = req.clone();
    pending.user_ids.clear();
    pending.events.clear();
    pending.conversation_id = conversation_id.to_string();
    pending.max_conversation_seq = max_conversation_seq;
    pending.delivery_mode = EventEnvelopeDeliveryMode::Ping as i32;
    pending.inline_events_truncated = true;
    pending
}

pub(super) fn merge_pending_conversation_ping(
    mut existing: access_gateway::PushEventRequest,
    incoming: access_gateway::PushEventRequest,
) -> access_gateway::PushEventRequest {
    existing.max_conversation_seq = existing
        .max_conversation_seq
        .max(incoming.max_conversation_seq);
    existing.options = incoming.options.or(existing.options);
    existing.user_ids.clear();
    existing.events.clear();
    existing.delivery_mode = EventEnvelopeDeliveryMode::Ping as i32;
    existing.inline_events_truncated = true;
    existing
}
