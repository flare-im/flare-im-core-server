//! 同步编排的无 IO 规则：关键事件分级、批大小与分页上限、游标单调性、序号水位、快照分页游标。

use flare_im_core_protocol_grpc_types::Message;
use flare_im_core_protocol_grpc_types::common::{Event, EventType};
use flare_im_server_runtime::error::FlareError;

use crate::error::cursor_regression;

// ---- 关键事件分级 ----

/// 默认必须参与离线/增量回放的事件类型（与 `flare-storage/im-sync-design.md` 的事件分级一致：影响最终状态、需参与 seq 补齐）。
/// 插件卡片共享状态（`EVENT_MESSAGE_PLUGIN_STATE`）也在其中：离线回来后卡片要收敛到最新状态。
pub const DEFAULT_CRITICAL_EVENT_TYPES: [i32; 10] = [
    EventType::EventMessageRecall as i32,
    EventType::EventMessageEdit as i32,
    EventType::EventMessageDelete as i32,
    EventType::EventConversationUpdate as i32,
    EventType::EventConversationDelete as i32,
    EventType::EventPin as i32,
    EventType::EventUnpin as i32,
    EventType::EventMark as i32,
    EventType::EventUnmark as i32,
    EventType::EventMessagePluginState as i32,
];

/// 若请求未指定 `event_types`，则补全为关键事件集合，避免客户端漏传导致状态不一致。
pub fn normalize_query_event_types(event_types: &mut Vec<i32>) {
    if event_types.is_empty() {
        *event_types = DEFAULT_CRITICAL_EVENT_TYPES.to_vec();
    }
}

// ---- 批大小与分页上限 ----

// 同步批大小与分页上限（保护读侧与网关，保证「可渐进拉齐」而非单次巨包）。

/// 单会话快照内消息条数上限（与存储读侧 clamp 对齐思路）。
pub const MAX_MESSAGES_PER_CONVERSATION: i32 = 100;

/// 单次事件查询条数上限。
pub const MAX_QUERY_EVENTS_LIMIT: i32 = 500;

/// 单次批量消息同步的会话数量上限（独立于每会话页大小与并发上限）。
pub const MAX_MULTI_SYNC_CONVERSATIONS: usize = 100;

/// 快照分页：每页最少会话数（用于 `has_more` 计算）。
pub const MIN_SNAPSHOT_PAGE_SIZE: i32 = 1;

#[inline]
pub fn clamp_messages_per_conversation(n: i32) -> i32 {
    if n <= 0 {
        0
    } else {
        n.min(MAX_MESSAGES_PER_CONVERSATION)
    }
}

#[inline]
pub fn clamp_query_events_limit(n: i32) -> i32 {
    if n <= 0 {
        MAX_QUERY_EVENTS_LIMIT.min(100)
    } else {
        n.min(MAX_QUERY_EVENTS_LIMIT)
    }
}

// ---- 游标单调性 ----

/// 用户在某会话的同步游标只允许单调前移；多端并发时取较大值合并，避免误报回退。
pub fn merge_cursor_monotonic(previous_last_seq: Option<i64>, new_last_seq: i64) -> i64 {
    match previous_last_seq {
        Some(p) => new_last_seq.max(p),
        None => new_last_seq,
    }
}

/// 显式回退（小于已存水位）仍拒绝，供需要严格校验的路径使用。
pub fn ensure_cursor_monotonic(
    previous_last_seq: Option<i64>,
    new_last_seq: i64,
) -> Result<(), FlareError> {
    if let Some(p) = previous_last_seq
        && new_last_seq < p
    {
        return Err(cursor_regression(p, new_last_seq));
    }
    Ok(())
}

// ---- 序号水位 ----

/// 从快照条目的会话水位中取全局水位（多会话取 max last_conversation_seq）。
pub fn snapshot_global_seq(last_conversation_seqs: impl IntoIterator<Item = u64>) -> i64 {
    last_conversation_seqs
        .into_iter()
        .map(|seq| seq as i64)
        .max()
        .unwrap_or(0)
}

pub fn max_seq_from_proto_messages(messages: &[Message]) -> i64 {
    messages
        .iter()
        .map(|m| m.conversation_seq as i64)
        .max()
        .unwrap_or(0)
}

/// 事件列表最大会话 seq（`Event.conversation_seq`）。
pub fn max_seq_from_events(events: &[Event]) -> i64 {
    events
        .iter()
        .map(|e| e.conversation_seq as i64)
        .max()
        .unwrap_or(0)
}

// ---- 快照分页游标 ----

/// 快照分页游标：`millis|conversation_id`，按 `(last_timestamp_ms, conversation_id)` 字典序翻页。
/// 兼容纯 `millis` 形式（客户端持久化的是 u64 毫秒水位）→ 视为 `(ms, "")`。
/// 旧实现对纯 ms 游标返回 None（当冷启全量），导致增量列表同步从未生效。
pub fn parse_snapshot_cursor(cursor: &str) -> Option<(i64, String)> {
    if cursor.is_empty() {
        return None;
    }
    match cursor.split_once('|') {
        Some((ms, cid)) => {
            let ms = ms.parse::<i64>().ok()?;
            Some((ms, cid.to_string()))
        }
        None => cursor.parse::<i64>().ok().map(|ms| (ms, String::new())),
    }
}

pub fn build_snapshot_cursor(ms: i64, conversation_id: &str) -> String {
    format!("{ms}|{conversation_id}")
}
