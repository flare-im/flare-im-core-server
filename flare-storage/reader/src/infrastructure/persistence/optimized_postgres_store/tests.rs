use std::sync::Arc;

use super::{CONVERSATION_EVENT_HIGH_WATER_SQL, PgMessageStorage};
use crate::domain::repository::message_storage::MessageStorage;
use crate::infrastructure::persistence::postgres_base::PostgresBaseStorage;
use flare_im_core_contracts::Ctx;
use flare_im_server_runtime::context::Context;
use flare_im_server_runtime::error::{ErrorCode, FlareError, Result};

#[test]
fn conversation_high_water_uses_durable_event_stream() {
    assert!(CONVERSATION_EVENT_HIGH_WATER_SQL.contains("FROM events"));
    assert!(!CONVERSATION_EVENT_HIGH_WATER_SQL.contains("FROM messages"));
}

#[test]
fn replay_masks_only_edits_of_globally_deleted_messages_and_keeps_their_seq() {
    use super::{ProtoEvent, ProtoEventPayload, redact_deleted_edit_events};
    use flare_proto::common::message_content::Content;
    use flare_proto::common::{
        EventType, MessageContent, MessageDeleteEvent, MessageEditEvent, ReactionEvent, TextContent,
    };
    use std::collections::HashSet;

    let edit = |seq, id: &str| ProtoEvent {
        conversation_seq: seq,
        r#type: EventType::EventMessageEdit as i32,
        payload: Some(ProtoEventPayload::Edit(MessageEditEvent {
            server_msg_id: id.into(),
            reason: "private edit reason".into(),
            new_content: Some(MessageContent {
                content: Some(Content::Text(TextContent {
                    text: "edited body".into(),
                    ..Default::default()
                })),
            }),
            ..Default::default()
        })),
        ..Default::default()
    };
    let mut events = [
        edit(21, "hidden"),
        edit(22, "visible"),
        ProtoEvent {
            payload: Some(ProtoEventPayload::Delete(MessageDeleteEvent {
                server_msg_id: "hidden".into(),
                ..Default::default()
            })),
            ..Default::default()
        },
        ProtoEvent {
            payload: Some(ProtoEventPayload::Reaction(ReactionEvent {
                server_msg_id: "hidden".into(),
                ..Default::default()
            })),
            ..Default::default()
        },
    ];
    redact_deleted_edit_events(&mut events, &HashSet::from(["hidden".into()]));
    assert_eq!(events[0].conversation_seq, 21);
    assert_eq!(events[0].r#type, EventType::EventMessageEdit as i32);
    assert!(events[0].payload.is_none());
    assert!(matches!(
        events[1].payload,
        Some(ProtoEventPayload::Edit(_))
    ));
    assert!(matches!(
        events[2].payload,
        Some(ProtoEventPayload::Delete(_))
    ));
    assert!(matches!(
        events[3].payload,
        Some(ProtoEventPayload::Reaction(_))
    ));
}

fn storage() -> PgMessageStorage {
    // 端口 1 不监听：真正发出的查询会是连接错误，不会是参数错误。
    let pool = sqlx::postgres::PgPoolOptions::new()
        .acquire_timeout(std::time::Duration::from_millis(200))
        .connect_lazy("postgres://flare@127.0.0.1:1/none")
        .expect("lazy pool");
    PgMessageStorage::new(PostgresBaseStorage { pool, cache: None }, None, None)
}

/// 读接口的几种代表：经 `tenant_id_from_ctx` 的、以及以前各自写 `unwrap_or("0")` 的三处。
async fn reads(storage: &PgMessageStorage, ctx: &Ctx) -> Vec<(&'static str, Result<()>)> {
    vec![
        (
            "get_message",
            storage.get_message(ctx, "m1").await.map(drop),
        ),
        ("list_all_tags", storage.list_all_tags(ctx).await.map(drop)),
        (
            "count_messages",
            storage
                .count_messages(ctx, "c1", None, None, None)
                .await
                .map(drop),
        ),
        (
            "search_messages",
            storage
                .search_messages(ctx, &[], None, None, 10)
                .await
                .map(drop),
        ),
        (
            "query_message_events",
            storage
                .query_message_events(ctx, "m1", None, 10, 0)
                .await
                .map(drop),
        ),
    ]
}

fn is_tenant_required(error: &FlareError) -> bool {
    error.code() == Some(ErrorCode::InvalidParameter) && error.reason().contains("tenant required")
}

/// 读路径缺租户（含空白）即 `InvalidParameter`，在发出 SQL 之前返回，不再按租户 "0" 去读
/// （W12-T）；显式的租户（含 "0"）越过检查去查库，这里得到的是连接错误。
#[tokio::test]
async fn reads_require_a_context_tenant_instead_of_reading_tenant_zero() {
    let storage = storage();
    for ctx in [
        Context::with_request_id("req").with_user_id("alice"),
        Context::with_request_id("req")
            .with_user_id("alice")
            .with_tenant_id("  "),
    ] {
        let ctx: Ctx = Arc::new(ctx);
        for (read, result) in reads(&storage, &ctx).await {
            let error = result.expect_err(read);
            assert!(is_tenant_required(&error), "{read}: {error}");
        }
    }

    for tenant in ["0", "tenant-a"] {
        let ctx: Ctx = Arc::new(Context::with_request_id("req").with_tenant_id(tenant));
        for (read, result) in reads(&storage, &ctx).await {
            let error = result.expect_err("no database behind the lazy pool");
            assert!(!is_tenant_required(&error), "{tenant} {read}: {error}");
        }
    }
}

/// 操作历史的类型串按 Writer 写的 proto 取值名解析（W12-R）。修复前只认 `OPERATION_TYPE_*`
/// 与小写名，Writer 写的 `EVENT_*` 全部读成 Custom。期望值照 `event.proto` 写死，不用同一张映射现算。
#[test]
fn operation_type_names_written_by_the_writer_map_to_their_event_types() {
    use super::event_type_from_operation_type;
    use crate::domain::model::EventType;

    let cases = [
        ("EVENT_TYPE_UNSPECIFIED", EventType::Unspecified),
        ("EVENT_MESSAGE", EventType::Message),
        ("EVENT_MESSAGE_RECALL", EventType::MessageRecall),
        ("EVENT_MESSAGE_EDIT", EventType::MessageEdit),
        ("EVENT_MESSAGE_DELETE", EventType::MessageDelete),
        ("EVENT_READ_RECEIPT", EventType::ReadReceipt),
        ("EVENT_CONVERSATION_UPDATE", EventType::ConversationUpdate),
        ("EVENT_CONVERSATION_DELETE", EventType::ConversationDelete),
        ("EVENT_REACTION", EventType::Reaction),
        ("EVENT_PIN", EventType::Pin),
        ("EVENT_UNPIN", EventType::Unpin),
        ("EVENT_MARK", EventType::Mark),
        ("EVENT_UNMARK", EventType::Unmark),
        (
            "EVENT_MESSAGE_RETENTION_SCHEDULED",
            EventType::MessageBurnScheduled,
        ),
        ("EVENT_MESSAGE_RETENTION_EXPIRED", EventType::MessageBurned),
        (
            "EVENT_MESSAGE_RETENTION_PURGED",
            EventType::MessageHardDeleted,
        ),
        ("EVENT_CUSTOM", EventType::Custom),
    ];
    for (name, expected) in cases {
        assert_eq!(event_type_from_operation_type(name), expected, "{name}");
    }

    // 2026-03 之前的 Writer 写的旧串照原义读；认不出的串仍归 Custom。
    for (name, expected) in [
        ("OPERATION_TYPE_RECALL", EventType::MessageRecall),
        ("OPERATION_TYPE_REACTION_REMOVE", EventType::Reaction),
        ("unpin", EventType::Unpin),
        ("EVENT_SOMETHING_NEW", EventType::Custom),
        ("", EventType::Custom),
    ] {
        assert_eq!(event_type_from_operation_type(name), expected, "{name}");
    }
}
