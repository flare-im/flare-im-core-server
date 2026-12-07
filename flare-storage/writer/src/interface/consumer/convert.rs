//! 入站 MQ 解码：TOPIC_MESSAGE_CREATED 的消息 → 持久化命令，TOPIC_MESSAGE_EVENTS 的事件 → 领域事件。

use crate::application::commands::ProcessStoreMessageCommand;
use crate::domain::aggregate::{
    BurnScheduledPayload, BurnedPayload, DeletePayload, EditPayload, Event, EventPayload,
    EventType, HardDeletedPayload, MarkPayload, PinPayload, PluginStatePayload, ReactionPayload,
    ReadPayload, RecallPayload, UnmarkPayload, UnpinPayload,
};
use flare_im_core_contracts::Ctx;
use flare_im_core_contracts::app::normalize_optional_app_id;
use flare_im_core_contracts::message::message_from_proto;
use flare_im_core_protocol_grpc_types::common;
use flare_im_core_protocol_grpc_types::common::message_content::Content;
use prost::Message as ProstMessage;

/// 从 proto Event 转为领域 Event（common::Event 无 app_id/operator_id，由 metadata 注入，此处填空）
pub fn event_from_proto(p: &flare_im_core_protocol_grpc_types::common::Event) -> Event {
    let r#type = event_type_from_i32(p.r#type);
    let payload = p.payload.as_ref().and_then(event_payload_from_proto);
    Event {
        app_id: String::new(),
        conversation_id: p.conversation_id.clone(),
        seq: p.conversation_seq,
        r#type,
        created_at_ms: (p.created_at > 0).then_some(p.created_at),
        operator_id: String::new(), // proto 无此字段，由调用方从 metadata 注入
        event_seq: None,
        request_id: p.request_id.clone(),
        payload,
    }
}

/// 操作事件的消息头里没有应用：拒绝落库，由消费者投死信（不再按应用 `"0"` 写）。
pub const OPERATION_EVENT_WITHOUT_APP: &str = "operation event without an app header";

/// 为 JetStream 消费到的操作事件补全 `app_id` / `operator_id`（common::Event 无此字段）。
///
/// 应用只取生产方按已验证上下文写的消息头（`ctx`）；取不到返回
/// [`OPERATION_EVENT_WITHOUT_APP`]。显式的应用 `"0"` 照常处理。
pub fn enrich_operation_event_from_ctx(event: &mut Event, ctx: &Ctx) -> Result<(), &'static str> {
    if event.app_id.trim().is_empty() {
        event.app_id =
            normalize_optional_app_id(ctx.app_id()).ok_or(OPERATION_EVENT_WITHOUT_APP)?;
    }
    if event.operator_id.is_empty() {
        event.operator_id = ctx
            .user_id()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .unwrap_or_default();
    }
    Ok(())
}

fn event_type_from_i32(v: i32) -> EventType {
    match common::EventType::try_from(v) {
        Ok(common::EventType::EventMessage) => EventType::Message,
        Ok(common::EventType::EventMessageRecall) => EventType::MessageRecall,
        Ok(common::EventType::EventMessageEdit) => EventType::MessageEdit,
        Ok(common::EventType::EventMessageDelete) => EventType::MessageDelete,
        Ok(common::EventType::EventReadReceipt) => EventType::ReadReceipt,
        Ok(common::EventType::EventConversationUpdate) => EventType::ConversationUpdate,
        Ok(common::EventType::EventConversationDelete) => EventType::ConversationDelete,
        Ok(common::EventType::EventReaction) => EventType::Reaction,
        Ok(common::EventType::EventPin) => EventType::Pin,
        Ok(common::EventType::EventUnpin) => EventType::Unpin,
        Ok(common::EventType::EventMark) => EventType::Mark,
        Ok(common::EventType::EventUnmark) => EventType::Unmark,
        Ok(common::EventType::EventMessageRetentionScheduled) => EventType::MessageBurnScheduled,
        Ok(common::EventType::EventMessageRetentionExpired) => EventType::MessageBurned,
        Ok(common::EventType::EventMessageRetentionPurged) => EventType::MessageHardDeleted,
        Ok(common::EventType::EventCustom) => EventType::Custom,
        Ok(common::EventType::EventMessagePluginState) => EventType::PluginState,
        Ok(common::EventType::Unspecified) | Err(_) => EventType::Unspecified,
    }
}

fn event_payload_from_proto(
    p: &flare_im_core_protocol_grpc_types::common::event::Payload,
) -> Option<EventPayload> {
    use flare_im_core_protocol_grpc_types::common::event::Payload as P;
    Some(match p {
        P::Recall(r) => EventPayload::Recall(RecallPayload {
            server_msg_id: r.server_msg_id.clone(),
            reason: r.reason.clone(),
            time_limit_seconds: r.time_limit_seconds,
            allow_admin_recall: r.allow_admin_recall,
        }),
        P::Edit(e) => edit_payload_from_proto(e),
        P::Delete(d) => EventPayload::Delete(DeletePayload {
            server_msg_id: d.server_msg_id.clone(),
            delete_type: d.delete_type,
            scope: d.scope,
            target_user_id: d.target_user_id.clone(),
            reason: d.reason.clone(),
            notify_others: d.notify_others,
        }),
        P::Read(r) => EventPayload::Read(ReadPayload {
            conversation_id: r.conversation_id.clone(),
            read_seq: r.read_seq,
            user_id: r.user_id.clone(),
            message_ids: r.message_ids.clone(),
            read_at_ms: r.read_at,
            burn_after_read: None,
        }),
        P::Reaction(r) => EventPayload::Reaction(ReactionPayload {
            server_msg_id: r.server_msg_id.clone(),
            user_id: r.user_id.clone(),
            emoji: r.emoji.clone(),
            action: r.action,
        }),
        P::Pin(p) => EventPayload::Pin(PinPayload {
            server_msg_id: p.server_msg_id.clone(),
            pinned_by: p.pinned_by.clone(),
            reason: p.reason.clone(),
            expire_at_ms: p.expire_at.map(|seconds| seconds.saturating_mul(1000)),
            scope: p.scope,
        }),
        P::Unpin(u) => EventPayload::Unpin(UnpinPayload {
            server_msg_id: u.server_msg_id.clone(),
            unpinned_by: u.unpinned_by.clone(),
            scope: u.scope,
        }),
        P::Mark(m) => EventPayload::Mark(MarkPayload {
            server_msg_id: m.server_msg_id.clone(),
            user_id: m.user_id.clone(),
            mark_type: m.mark_type,
            color: m.color.clone(),
        }),
        P::Unmark(u) => EventPayload::Unmark(UnmarkPayload {
            server_msg_id: u.server_msg_id.clone(),
            user_id: u.user_id.clone(),
            mark_type: u.mark_type,
        }),
        P::RetentionScheduled(b) => burn_scheduled_payload_from_proto(b),
        P::RetentionExpired(b) => burned_payload_from_proto(b),
        P::RetentionPurged(b) => EventPayload::HardDeleted(HardDeletedPayload {
            app_id: String::new(),
            conversation_id: b.conversation_id.clone(),
            message_id: b.server_msg_id.clone(),
            server_id: b.server_msg_id.clone(),
            seq: None,
            reader_id: b.reader_id.clone(),
            burn_at: b.state.as_ref().and_then(|state| state.expire_at),
            burned_at: b.state.as_ref().and_then(|state| state.expired_at),
            event_time: b.purged_at,
        }),
        P::PluginState(s) => EventPayload::PluginState(PluginStatePayload {
            server_msg_id: s.server_msg_id.clone(),
            plugin_id: s.plugin_id.clone(),
            entity: s.entity.clone(),
            version: s.version,
            values_json: s.values_json.clone(),
        }),
        _ => return None,
    })
}

/// 编辑：新内容按 protobuf 编码存，纯文本另存一份供 extra 使用。
fn edit_payload_from_proto(e: &common::MessageEditEvent) -> EventPayload {
    EventPayload::Edit(EditPayload {
        server_msg_id: e.server_msg_id.clone(),
        new_content: e
            .new_content
            .as_ref()
            .and_then(|content| {
                let mut bytes = Vec::new();
                content.encode(&mut bytes).ok()?;
                Some(bytes)
            })
            .unwrap_or_default(),
        new_content_text: e
            .new_content
            .as_ref()
            .and_then(|content| match &content.content {
                Some(Content::Text(t)) => Some(t.text.clone()),
                _ => None,
            }),
        reason: e.reason.clone(),
        show_edited_mark: e.show_edited_mark,
    })
}

fn burn_scheduled_payload_from_proto(b: &common::MessageRetentionScheduledEvent) -> EventPayload {
    EventPayload::BurnScheduled(BurnScheduledPayload {
        app_id: String::new(),
        conversation_id: b.conversation_id.clone(),
        message_id: b.server_msg_id.clone(),
        server_id: b.server_msg_id.clone(),
        seq: None,
        reader_id: b.reader_id.clone(),
        burn_at: b
            .state
            .as_ref()
            .and_then(|state| state.expire_at)
            .unwrap_or_default(),
        event_time: b.scheduled_at,
    })
}

fn burned_payload_from_proto(b: &common::MessageRetentionExpiredEvent) -> EventPayload {
    EventPayload::Burned(BurnedPayload {
        app_id: String::new(),
        conversation_id: b.conversation_id.clone(),
        message_id: b.server_msg_id.clone(),
        server_id: b.server_msg_id.clone(),
        seq: None,
        reader_id: b.reader_id.clone(),
        burn_at: b
            .state
            .as_ref()
            .and_then(|state| state.expire_at)
            .unwrap_or_default(),
        burned_at: b.expired_at,
        event_time: b.expired_at,
    })
}

/// 从 common.Message 构建应用层命令（envelope 在 extra：__sync、__tags、metadata）
///
/// 不从消息体确定应用：`attributes` 是发送方提交、PreSend Hook 可整体改写的数据，其中的
/// `app_id`/`x-app-id` 不是应用来源。`app` 留空，由消费者按消息头填（见
/// `MessageCreatedHandler`）。
pub fn message_command_from_proto(
    msg: flare_im_core_protocol_grpc_types::common::Message,
) -> ProcessStoreMessageCommand {
    let payload =
        flare_im_core_contracts::abstractions::storage_payload::StorageMessagePayload::from_message(
            msg,
        );
    let message = payload.message.as_ref().map(message_from_proto);
    ProcessStoreMessageCommand {
        conversation_id: payload.conversation_id,
        message,
        sync: payload.sync,
        context: None,
        app: None,
        tags: payload.tags,
        metadata: payload.metadata,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flare_im_server_runtime::context::Context;
    use std::sync::Arc;

    fn operation_event() -> Event {
        event_from_proto(&flare_im_core_protocol_grpc_types::common::Event {
            conversation_id: "conv-a".to_string(),
            conversation_seq: 3,
            r#type: i32::from(common::EventType::EventMessageRecall),
            ..Default::default()
        })
    }

    /// 操作事件的应用只取消息头；缺失时拒绝，不再记作应用 "0"（W11-T）。
    #[test]
    fn operation_event_app_comes_from_the_header_context_only() {
        let mut event = operation_event();
        let ctx: Ctx = Arc::new(Context::with_request_id("req").with_app_id("app-a"));
        enrich_operation_event_from_ctx(&mut event, &ctx).expect("app present");
        assert_eq!(event.app_id, "app-a");

        let mut zero = operation_event();
        let ctx: Ctx = Arc::new(Context::with_request_id("req").with_app_id("0"));
        enrich_operation_event_from_ctx(&mut zero, &ctx).expect("explicit app 0");
        assert_eq!(zero.app_id, "0");

        for ctx in [
            Arc::new(Context::with_request_id("req")),
            Arc::new(Context::with_request_id("req").with_app_id(" ")),
        ] {
            let mut event = operation_event();
            assert_eq!(
                enrich_operation_event_from_ctx(&mut event, &ctx),
                Err(OPERATION_EVENT_WITHOUT_APP)
            );
            assert!(event.app_id.is_empty());
        }
    }

    #[test]
    fn message_attributes_never_set_the_command_app() {
        let msg = flare_im_core_protocol_grpc_types::common::Message {
            server_id: "msg-a".to_string(),
            conversation_id: "conv-a".to_string(),
            attributes: [
                ("app_id".to_string(), "app-b".to_string()),
                ("x-app-id".to_string(), "app-c".to_string()),
            ]
            .into_iter()
            .collect(),
            ..Default::default()
        };
        assert!(message_command_from_proto(msg).app.is_none());
    }

    /// proto 有的事件类型解码成领域类型后，落库方向（infrastructure 的 `event_to_proto`）还原成同一个取值。
    #[test]
    fn inbound_event_type_round_trips_through_the_persisted_value() {
        for proto in 1..=17 {
            let event = event_from_proto(&flare_im_core_protocol_grpc_types::common::Event {
                r#type: proto,
                ..Default::default()
            });
            assert_ne!(event.r#type, EventType::Unspecified, "{proto}");
            assert_eq!(
                crate::infrastructure::mapping::proto::event_to_proto(&event).r#type,
                proto
            );
        }
        assert_eq!(event_type_from_i32(0), EventType::Unspecified);
        assert_eq!(event_type_from_i32(99), EventType::Unspecified);
    }
}
