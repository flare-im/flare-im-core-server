use super::*;
use crate::domain::aggregate::{
    ConversationMessageHead, EditHistoryEntry, Event, EventType, FilterExpression, MessageUpdate,
    MessageWriteLedgerEntry, MessageWriteLedgerQuery, PinnedMessage, ReactionItem, ReadListEntry,
    SyncCursor, VisibilityStatus,
};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use flare_im_server_runtime::context::Context;
use flare_im_server_runtime::error::Result as AnyhowResult;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

#[derive(Default)]
struct RecordingStorage {
    seen_app_id: Arc<Mutex<Option<String>>>,
    seen_user_id: Arc<Mutex<Option<String>>>,
    messages: Vec<Message>,
}

#[async_trait]
impl MessageStorage for RecordingStorage {
    async fn query_messages(
        &self,
        _ctx: &flare_im_core_contracts::Ctx,
        _conversation_id: &str,
        user_id: Option<&str>,
        _start_time: Option<DateTime<Utc>>,
        _end_time: Option<DateTime<Utc>>,
        _limit: i32,
        _include_burned_placeholder: bool,
    ) -> AnyhowResult<Vec<Message>> {
        *self.seen_user_id.lock().unwrap() = user_id.map(str::to_string);
        Ok(Vec::new())
    }

    async fn query_messages_by_seq(
        &self,
        _ctx: &flare_im_core_contracts::Ctx,
        _conversation_id: &str,
        _user_id: Option<&str>,
        _after_seq: i64,
        _before_seq: Option<i64>,
        _limit: i32,
        _include_burned_placeholder: bool,
    ) -> AnyhowResult<Vec<Message>> {
        Ok(self.messages.clone())
    }

    async fn query_conversations_message_windows(
        &self,
        _ctx: &flare_im_core_contracts::Ctx,
        _targets: &[(String, i64)],
        _user_id: Option<&str>,
        _per_conversation_limit: i32,
        _newest_window: bool,
        _include_burned_placeholder: bool,
    ) -> AnyhowResult<Vec<(String, Vec<Message>)>> {
        Ok(vec![("c".into(), self.messages.clone())])
    }

    async fn count_messages(
        &self,
        _ctx: &flare_im_core_contracts::Ctx,
        _conversation_id: &str,
        _user_id: Option<&str>,
        _start_time: Option<DateTime<Utc>>,
        _end_time: Option<DateTime<Utc>>,
    ) -> AnyhowResult<i64> {
        unimplemented!()
    }

    async fn get_message(
        &self,
        _ctx: &flare_im_core_contracts::Ctx,
        _message_id: &str,
    ) -> AnyhowResult<Option<Message>> {
        unimplemented!()
    }

    async fn get_message_timestamp(
        &self,
        _ctx: &flare_im_core_contracts::Ctx,
        _message_id: &str,
    ) -> AnyhowResult<Option<DateTime<Utc>>> {
        unimplemented!()
    }

    async fn update_message(
        &self,
        _ctx: &flare_im_core_contracts::Ctx,
        _message_id: &str,
        _updates: MessageUpdate,
    ) -> AnyhowResult<()> {
        unimplemented!()
    }

    async fn batch_update_visibility(
        &self,
        _ctx: &flare_im_core_contracts::Ctx,
        _message_ids: &[String],
        _user_id: &str,
        _visibility: VisibilityStatus,
    ) -> AnyhowResult<usize> {
        unimplemented!()
    }

    async fn search_messages(
        &self,
        _ctx: &flare_im_core_contracts::Ctx,
        _filters: &[FilterExpression],
        _start_time: Option<DateTime<Utc>>,
        _end_time: Option<DateTime<Utc>>,
        _limit: i32,
    ) -> AnyhowResult<Vec<Message>> {
        unimplemented!()
    }

    async fn update_message_attributes(
        &self,
        _ctx: &flare_im_core_contracts::Ctx,
        _message_id: &str,
        _attributes: HashMap<String, String>,
        _tags: Vec<String>,
    ) -> AnyhowResult<()> {
        unimplemented!()
    }

    async fn list_all_tags(
        &self,
        _ctx: &flare_im_core_contracts::Ctx,
    ) -> AnyhowResult<Vec<String>> {
        unimplemented!()
    }

    async fn query_message_operations(
        &self,
        _ctx: &flare_im_core_contracts::Ctx,
        _message_id: &str,
    ) -> AnyhowResult<Vec<Event>> {
        unimplemented!()
    }

    async fn query_message_events(
        &self,
        _ctx: &flare_im_core_contracts::Ctx,
        _message_id: &str,
        _event_types: Option<&[EventType]>,
        _limit: i32,
        _offset: i64,
    ) -> AnyhowResult<(Vec<Event>, bool)> {
        unimplemented!()
    }

    async fn query_message_edit_history(
        &self,
        _ctx: &flare_im_core_contracts::Ctx,
        _message_id: &str,
    ) -> AnyhowResult<Vec<EditHistoryEntry>> {
        unimplemented!()
    }

    async fn query_message_read_records(
        &self,
        _ctx: &flare_im_core_contracts::Ctx,
        _message_id: &str,
    ) -> AnyhowResult<Vec<ReadListEntry>> {
        unimplemented!()
    }

    async fn query_message_visibility(
        &self,
        _ctx: &flare_im_core_contracts::Ctx,
        _message_id: &str,
        _user_id: &str,
    ) -> AnyhowResult<Option<VisibilityStatus>> {
        unimplemented!()
    }

    async fn query_message_reactions(
        &self,
        _ctx: &flare_im_core_contracts::Ctx,
        _message_id: &str,
    ) -> AnyhowResult<Vec<ReactionItem>> {
        unimplemented!()
    }

    async fn query_message_write_ledger(
        &self,
        _ctx: &flare_im_core_contracts::Ctx,
        _query: MessageWriteLedgerQuery,
    ) -> AnyhowResult<(Vec<MessageWriteLedgerEntry>, bool)> {
        unimplemented!()
    }

    async fn query_pinned_messages(
        &self,
        _ctx: &flare_im_core_contracts::Ctx,
        _conversation_id: &str,
    ) -> AnyhowResult<Vec<PinnedMessage>> {
        unimplemented!()
    }

    async fn query_events(
        &self,
        _ctx: &flare_im_core_contracts::Ctx,
        app_id: &str,
        _conversation_id: &str,
        _after_seq: i64,
        _before_seq: i64,
        _limit: i32,
        _event_type_filter: Vec<i32>,
    ) -> AnyhowResult<Vec<Event>> {
        *self.seen_app_id.lock().expect("app mutex poisoned") = Some(app_id.to_string());
        Ok(vec![])
    }

    async fn get_conversation_max_seq(
        &self,
        _ctx: &flare_im_core_contracts::Ctx,
        _app_id: &str,
        _conversation_id: &str,
    ) -> AnyhowResult<Option<i64>> {
        unimplemented!()
    }

    async fn get_conversation_message_head(
        &self,
        _ctx: &flare_im_core_contracts::Ctx,
        _conversation_id: &str,
    ) -> AnyhowResult<Option<ConversationMessageHead>> {
        unimplemented!()
    }

    async fn get_sync_cursor(
        &self,
        _ctx: &flare_im_core_contracts::Ctx,
        _app_id: &str,
        _user_id: &str,
        _conversation_id: &str,
    ) -> AnyhowResult<Option<SyncCursor>> {
        unimplemented!()
    }

    async fn get_sync_snapshot(
        &self,
        _ctx: &flare_im_core_contracts::Ctx,
        _app_id: &str,
        _user_id: &str,
        _conversation_ids: &[String],
        _messages_per_conversation: i32,
    ) -> AnyhowResult<Vec<(String, Vec<Message>, i64)>> {
        unimplemented!()
    }

    async fn update_sync_cursor(
        &self,
        _ctx: &flare_im_core_contracts::Ctx,
        _app_id: &str,
        _user_id: &str,
        _conversation_id: &str,
        _last_synced_seq: i64,
        _last_synced_ts: i64,
        _device_id: Option<&str>,
    ) -> AnyhowResult<()> {
        unimplemented!()
    }
}

/// 已分类的存储错误原样上报（gRPC 层按错误码回 DEADLINE_EXCEEDED、UNIMPLEMENTED 等），只有
/// 未分类的系统错误包成数据库错误。修复前除「暂不可用」外都被包成数据库错误。
fn retained_storage() -> Arc<RecordingStorage> {
    use flare_im_core_protocol::common::{ContentVisibility, MessageContent};
    let mut message = Message {
        server_id: "m".into(),
        conversation_id: "c".into(),
        sender_id: "author".into(),
        conversation_seq: 5,
        content: Some(MessageContent::default()),
        ..Default::default()
    };
    message
        .enable_retention_after_read(10, ContentVisibility::Purged)
        .unwrap();
    message.retention_state.as_mut().unwrap().expire_at = Some(i64::MAX);
    Arc::new(RecordingStorage {
        messages: vec![message],
        ..Default::default()
    })
}

#[tokio::test]
async fn retention_without_availability_cannot_publish_a_live_recipient_copy() {
    let ctx = Arc::new(Context::with_request_id("history").with_app_id("app"));
    let handler = MessageStorageQueryHandler::new(retained_storage());
    let page = handler
        .handle_query_conversations_message_windows(
            &ctx,
            &[("c".into(), 0)],
            Some("recipient"),
            10,
            true,
            true,
        )
        .await;
    assert!(
        page.is_err(),
        "missing availability must fail closed, not leak or mark permanent expiry"
    );
}

struct Receipts;

#[async_trait]
impl RetentionReadPort for Receipts {
    async fn available(
        &self,
        app_id: &str,
        viewer: &str,
        targets: &[crate::domain::ports::RetentionTarget<'_>],
    ) -> Result<Vec<bool>> {
        assert_eq!(app_id, "app");
        assert_eq!(targets.len(), 1);
        assert_eq!(targets[0].conversation_id, "c");
        assert_eq!(targets[0].server_id, "m");
        assert_eq!(targets[0].sender_id, "author");
        Ok(vec![viewer == "unread"])
    }
}

#[tokio::test]
async fn retention_consumed_is_final_per_viewer_across_seq_and_window_reads() {
    use flare_im_core_protocol::common::{ContentVisibility, MessageRetentionLifecycle};
    let ctx = Arc::new(Context::with_request_id("history").with_app_id("app"));
    let handler =
        MessageStorageQueryHandler::new(retained_storage()).with_retention(Arc::new(Receipts));
    for (viewer, expected, visibility) in [
        (
            "read",
            MessageRetentionLifecycle::Expired,
            ContentVisibility::Purged,
        ),
        (
            "unread",
            MessageRetentionLifecycle::Active,
            ContentVisibility::Hidden,
        ),
    ] {
        let page = handler
            .handle_query_messages_by_seq(
                &ctx,
                QueryMessagesBySeqQuery {
                    user_id: Some(viewer.to_owned()),
                    conversation_id: "c".into(),
                    after_seq: 0,
                    before_seq: None,
                    limit: 10,
                    include_burned_placeholder: true,
                },
            )
            .await
            .unwrap();
        let windows = handler
            .handle_query_conversations_message_windows(
                &ctx,
                &[("c".into(), 0)],
                Some(viewer),
                10,
                true,
                true,
            )
            .await
            .unwrap();
        for row in [&page.messages[0], &windows[0].messages[0]] {
            assert_eq!(row.retention_lifecycle(), expected);
            assert_eq!(
                row.retention_state.as_ref().unwrap().content_visibility(),
                visibility
            );
            assert!(row.content.is_none());
            assert_eq!(row.conversation_seq, 5);
        }
    }
}

#[test]
fn retention_expired_or_missing_deadline_never_reopens_even_without_a_cache() {
    use flare_im_core_protocol::common::{ContentVisibility, MessageRetentionLifecycle};
    for deadline in [None, Some(1)] {
        let mut row = retained_storage().messages[0].clone();
        row.retention_state.as_mut().unwrap().expire_at = deadline;
        assert!(retention::message(&mut row).is_none());
        assert_eq!(
            row.retention_lifecycle(),
            MessageRetentionLifecycle::Expired
        );
        assert_eq!(
            row.retention_state.as_ref().unwrap().content_visibility(),
            ContentVisibility::Purged
        );
        assert!(row.content.is_none());
    }
}

#[test]
fn classified_storage_errors_keep_their_code() {
    use flare_im_server_runtime::error::FlareError;
    use flare_im_server_runtime::flare_err;
    for code in [
        ErrorCode::ServiceUnavailable,
        ErrorCode::OperationTimeout,
        ErrorCode::DeserializationError,
        ErrorCode::OperationNotSupported,
        ErrorCode::InvalidParameter,
        ErrorCode::PermissionDenied,
        ErrorCode::DatabaseError,
    ] {
        let err = storage_error(flare_err!(code, "x"), "query");
        assert_eq!(err.code(), Some(code), "{err}");
    }
    let wrapped = storage_error(FlareError::system("pool exploded at 10.0.0.7"), "query");
    assert_eq!(wrapped.code(), Some(ErrorCode::DatabaseError), "{wrapped}");
}

/// 没有实现标记查询与导出任务的后端报「不支持」（gRPC UNIMPLEMENTED），不是未分类的系统错误
/// （修复前 gRPC 层只能回 INTERNAL）。
#[tokio::test]
async fn default_storage_capabilities_are_reported_as_unsupported() {
    use crate::domain::aggregate::MessageExportTaskDraft;
    let storage = RecordingStorage::default();
    let ctx: flare_im_core_contracts::Ctx =
        Arc::new(Context::with_request_id("req-defaults").with_app_id("app-a"));
    let marks = storage.query_message_marks(&ctx, "m1").await.unwrap_err();
    assert_eq!(
        marks.code(),
        Some(ErrorCode::OperationNotSupported),
        "{marks}"
    );
    let export = storage
        .create_message_export_task(
            &ctx,
            MessageExportTaskDraft {
                task_id: "t1".into(),
                app_id: "app-a".into(),
                conversation_id: "c1".into(),
                start_time: 0,
                end_time: 0,
                filters: Vec::new(),
                requested_by: None,
                request_id: "req-defaults".into(),
                trace_id: String::new(),
            },
        )
        .await
        .unwrap_err();
    assert_eq!(
        export.code(),
        Some(ErrorCode::OperationNotSupported),
        "{export}"
    );
}

/// 按时间分页读按调用方用户的可见性读：用户交给存储，存储据此套用可见下限（入群前、
/// 清空记录前的消息不返回）。以前写死 `None`，首屏读到的是不分用户的共享视图。
#[tokio::test]
async fn query_messages_reads_with_the_callers_visibility() {
    let storage = Arc::new(RecordingStorage::default());
    let seen_user = storage.seen_user_id.clone();
    let handler = MessageStorageQueryHandler::new(storage);
    let ctx: flare_im_core_contracts::Ctx =
        Arc::new(Context::with_request_id("req-first-screen").with_app_id("app-a"));

    handler
        .handle_query_messages_with_pagination(
            &ctx,
            QueryMessagesQuery {
                user_id: Some("new-member".to_string()),
                conversation_id: "group-a".to_string(),
                start_time: 0,
                end_time: 0,
                limit: 20,
                cursor: None,
                include_burned_placeholder: false,
            },
        )
        .await
        .expect("query should succeed");

    assert_eq!(seen_user.lock().unwrap().as_deref(), Some("new-member"));
}

#[tokio::test]
async fn query_conversation_events_page_passes_context_app_to_storage() {
    let storage = Arc::new(RecordingStorage::default());
    let seen_app = storage.seen_app_id.clone();
    let handler = MessageStorageQueryHandler::new(storage);
    let ctx: flare_im_core_contracts::Ctx =
        Arc::new(Context::with_request_id("req-sync-events").with_app_id("app-a"));

    handler
        .query_conversation_events_page(
            &ctx,
            QueryConversationEventsQuery {
                conversation_id: "conversation-a".to_string(),
                after_seq: 0,
                before_seq: 0,
                limit: 10,
                event_type_filter: vec![],
            },
        )
        .await
        .expect("query should succeed");

    assert_eq!(
        seen_app.lock().expect("app mutex poisoned").as_deref(),
        Some("app-a")
    );
}
