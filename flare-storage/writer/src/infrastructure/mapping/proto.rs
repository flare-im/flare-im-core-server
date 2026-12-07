//! 领域模型 → proto 的出站映射：事件流落库与 Redis 热缓存用（入站 MQ 解码在 `interface/consumer/convert.rs`）。

use crate::domain::aggregate::{Event, EventPayload, EventType};
use flare_im_core_protocol_grpc_types::common;

pub use flare_im_core_contracts::message::message_to_proto;

/// 从领域 Event 转为 proto Event（用于持久化；common::Event 无 app_id/operator_id，operator 由 metadata 注入）
pub fn event_to_proto(e: &Event) -> flare_im_core_protocol_grpc_types::common::Event {
    let payload = e.payload.as_ref().and_then(event_payload_to_proto);
    flare_im_core_protocol_grpc_types::common::Event {
        conversation_id: e.conversation_id.clone(),
        conversation_seq: e.seq,
        r#type: event_type_to_proto_i32(e.r#type),
        created_at: e.created_at_ms.unwrap_or_default(),
        event_id: format!("{}:{}", e.conversation_id, e.seq),
        request_id: e.request_id.clone(),
        payload,
    }
}

/// 领域事件类型 → `flare.common.v1.EventType` 的取值（`events.event_type` 列与 `Event.type` 存的都是它）。
///
/// 领域枚举的判别值与 proto 不同（领域多了 Typing/Presence，从 6 起错位），不能用
/// `as i32`：以前这里直接 `e.r#type as i32`，反应事件（领域 11）落成 `EVENT_MARK`（11），置顶（12）
/// 落成 `EVENT_UNMARK`，Reader 按 proto 类型解码内层载荷，反应解不开（W10-S1 F1 的
/// `decode Mark event payload`），置顶则被静默解成取消标记。proto 没有的领域类型记为未指定。
fn event_type_to_proto_i32(t: EventType) -> i32 {
    use common::EventType as P;
    let proto = match t {
        EventType::Message => P::EventMessage,
        EventType::MessageRecall => P::EventMessageRecall,
        EventType::MessageEdit => P::EventMessageEdit,
        EventType::MessageDelete => P::EventMessageDelete,
        EventType::ReadReceipt => P::EventReadReceipt,
        EventType::ConversationUpdate => P::EventConversationUpdate,
        EventType::ConversationDelete => P::EventConversationDelete,
        EventType::Reaction => P::EventReaction,
        EventType::Pin => P::EventPin,
        EventType::Unpin => P::EventUnpin,
        EventType::Mark => P::EventMark,
        EventType::Unmark => P::EventUnmark,
        EventType::MessageBurnScheduled => P::EventMessageRetentionScheduled,
        EventType::MessageBurned => P::EventMessageRetentionExpired,
        EventType::MessageHardDeleted => P::EventMessageRetentionPurged,
        EventType::PluginState => P::EventMessagePluginState,
        EventType::Custom => P::EventCustom,
        EventType::Typing | EventType::Presence | EventType::Unspecified => P::Unspecified,
    };
    i32::from(proto)
}

fn event_payload_to_proto(
    p: &EventPayload,
) -> Option<flare_im_core_protocol_grpc_types::common::event::Payload> {
    use flare_im_core_protocol_grpc_types::common::event::Payload as P;
    Some(match p {
        EventPayload::Recall(r) => P::Recall(common::MessageRecallEvent {
            server_msg_id: r.server_msg_id.clone(),
            reason: r.reason.clone(),
            time_limit_seconds: r.time_limit_seconds,
            allow_admin_recall: r.allow_admin_recall,
        }),
        EventPayload::Edit(e) => P::Edit(common::MessageEditEvent {
            server_msg_id: e.server_msg_id.clone(),
            new_content: flare_im_core_protocol_grpc_types::decode_message_content(&e.new_content)
                .ok(),
            reason: e.reason.clone(),
            show_edited_mark: e.show_edited_mark,
        }),
        EventPayload::Delete(d) => P::Delete(common::MessageDeleteEvent {
            server_msg_id: d.server_msg_id.clone(),
            delete_type: d.delete_type,
            scope: d.scope,
            target_user_id: d.target_user_id.clone(),
            reason: d.reason.clone(),
            notify_others: d.notify_others,
        }),
        EventPayload::Read(r) => P::Read(common::ReadReceiptEvent {
            conversation_id: r.conversation_id.clone(),
            read_seq: r.read_seq,
            user_id: r.user_id.clone(),
            message_ids: r.message_ids.clone(),
            read_at: r.read_at_ms,
        }),
        EventPayload::Reaction(r) => P::Reaction(common::ReactionEvent {
            server_msg_id: r.server_msg_id.clone(),
            user_id: r.user_id.clone(),
            emoji: r.emoji.clone(),
            action: r.action,
        }),
        EventPayload::Pin(p) => P::Pin(common::PinEvent {
            server_msg_id: p.server_msg_id.clone(),
            pinned_by: p.pinned_by.clone(),
            reason: p.reason.clone(),
            expire_at: p.expire_at_ms.map(|ms| ms.div_euclid(1000)),
            scope: p.scope,
        }),
        EventPayload::Unpin(u) => P::Unpin(common::UnpinEvent {
            server_msg_id: u.server_msg_id.clone(),
            unpinned_by: u.unpinned_by.clone(),
            scope: u.scope,
        }),
        EventPayload::Mark(m) => P::Mark(common::MarkEvent {
            server_msg_id: m.server_msg_id.clone(),
            user_id: m.user_id.clone(),
            mark_type: m.mark_type,
            color: m.color.clone(),
        }),
        EventPayload::Unmark(u) => P::Unmark(common::UnmarkEvent {
            server_msg_id: u.server_msg_id.clone(),
            user_id: u.user_id.clone(),
            mark_type: u.mark_type,
        }),
        EventPayload::BurnScheduled(b) => {
            P::RetentionScheduled(common::MessageRetentionScheduledEvent {
                conversation_id: b.conversation_id.clone(),
                server_msg_id: b.message_id.clone(),
                reader_id: b.reader_id.clone(),
                policy: Some(retention_policy_at(b.burn_at)),
                state: Some(retention_state_scheduled(b.reader_id.clone(), b.burn_at)),
                scheduled_at: b.event_time,
            })
        }
        EventPayload::Burned(b) => P::RetentionExpired(common::MessageRetentionExpiredEvent {
            conversation_id: b.conversation_id.clone(),
            server_msg_id: b.message_id.clone(),
            reader_id: b.reader_id.clone(),
            state: Some(retention_state_expired(
                b.reader_id.clone(),
                b.burn_at,
                b.burned_at,
            )),
            expired_at: b.burned_at,
        }),
        EventPayload::HardDeleted(b) => P::RetentionPurged(common::MessageRetentionPurgedEvent {
            conversation_id: b.conversation_id.clone(),
            server_msg_id: b.message_id.clone(),
            reader_id: b.reader_id.clone(),
            state: Some(retention_state_purged(
                b.reader_id.clone(),
                b.burn_at,
                b.burned_at,
                b.event_time,
            )),
            purged_at: b.event_time,
        }),
        EventPayload::PluginState(s) => P::PluginState(common::PluginStateEvent {
            server_msg_id: s.server_msg_id.clone(),
            plugin_id: s.plugin_id.clone(),
            entity: s.entity.clone(),
            version: s.version,
            values_json: s.values_json.clone(),
        }),
        EventPayload::Message(msg) => P::Message(message_to_proto(msg)),
        _ => return None,
    })
}

fn retention_policy_at(expire_at: i64) -> common::MessageRetentionPolicy {
    flare_im_core_contracts::message::burn_after_read_policy(None, Some(expire_at))
}

fn retention_state_scheduled(
    reader_id: Option<String>,
    expire_at: i64,
) -> common::MessageRetentionState {
    common::MessageRetentionState {
        lifecycle: i32::from(common::MessageRetentionLifecycle::Scheduled),
        content_visibility: i32::from(common::ContentVisibility::Available),
        first_triggered_at: None,
        expire_at: Some(expire_at),
        expired_at: None,
        purged_at: None,
        triggered_by_user_id: reader_id,
    }
}

fn retention_state_expired(
    reader_id: Option<String>,
    expire_at: i64,
    expired_at: i64,
) -> common::MessageRetentionState {
    common::MessageRetentionState {
        lifecycle: i32::from(common::MessageRetentionLifecycle::Expired),
        content_visibility: i32::from(common::ContentVisibility::Redacted),
        first_triggered_at: None,
        expire_at: Some(expire_at),
        expired_at: Some(expired_at),
        purged_at: None,
        triggered_by_user_id: reader_id,
    }
}

fn retention_state_purged(
    reader_id: Option<String>,
    expire_at: Option<i64>,
    expired_at: Option<i64>,
    purged_at: i64,
) -> common::MessageRetentionState {
    common::MessageRetentionState {
        lifecycle: i32::from(common::MessageRetentionLifecycle::Purged),
        content_visibility: i32::from(common::ContentVisibility::Purged),
        first_triggered_at: None,
        expire_at,
        expired_at,
        purged_at: Some(purged_at),
        triggered_by_user_id: reader_id,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn typed_event(r#type: EventType) -> Event {
        Event {
            app_id: "app-a".to_string(),
            conversation_id: "conv-a".to_string(),
            seq: 9,
            r#type,
            created_at_ms: None,
            operator_id: String::new(),
            event_seq: None,
            request_id: None,
            payload: None,
        }
    }

    /// 落库的 `Event.type` 是 proto `EventType` 的取值，不是领域枚举的判别值（W10-S1 F1：反应
    /// 曾落成 `EVENT_MARK`）。期望值照 `event.proto` 写死成数字，不用同一张映射表现算。
    #[test]
    fn persisted_event_type_is_the_proto_enum_value() {
        let cases = [
            (EventType::Message, 1),
            (EventType::MessageRecall, 2),
            (EventType::MessageEdit, 3),
            (EventType::MessageDelete, 4),
            (EventType::ReadReceipt, 5),
            (EventType::ConversationUpdate, 6),
            (EventType::ConversationDelete, 7),
            (EventType::Reaction, 8),
            (EventType::Pin, 9),
            (EventType::Unpin, 10),
            (EventType::Mark, 11),
            (EventType::Unmark, 12),
            (EventType::MessageBurnScheduled, 13),
            (EventType::MessageBurned, 14),
            (EventType::MessageHardDeleted, 15),
            (EventType::Custom, 16),
            (EventType::PluginState, 17),
            (EventType::Typing, 0),
            (EventType::Presence, 0),
            (EventType::Unspecified, 0),
        ];
        for (domain, proto) in cases {
            assert_eq!(
                event_to_proto(&typed_event(domain)).r#type,
                proto,
                "{domain:?}"
            );
        }
    }
}
