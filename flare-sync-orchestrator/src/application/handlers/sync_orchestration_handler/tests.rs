use super::*;
use flare_grpc_proto::conversation::{
    ConversationBootstrapResponse, UpdateConversationUserSettingsRequest,
    UpdateUserNotificationSettingsRequest,
};
use flare_im_server_runtime::context::Context;
use std::sync::Mutex;

/// 快照分页缓存不再把缺租户的请求记到租户 "0" 名下（W11-T）；显式租户 "0" 照常。
#[test]
fn snapshot_requires_a_context_tenant() {
    for missing in [
        Context::with_request_id("req"),
        Context::with_request_id("req").with_tenant_id(""),
    ] {
        let ctx: Ctx = Arc::new(missing);
        let error = snapshot_tenant(&ctx).expect_err("no tenant");
        assert_eq!(error.code(), Some(ErrorCode::InvalidParameter));
    }
    let zero: Ctx = Arc::new(Context::with_request_id("req").with_tenant_id("0"));
    assert_eq!(snapshot_tenant(&zero).unwrap(), "0");
}

/// channel_id 必须以会话自身为准，不能被单条消息污染。
///
/// channel_id 对群聊就是群 ID，端上据此查群名。曾经只对单聊做了这个保护，
/// 群聊走「消息优先」——一条 channel_id 缺省的群消息就把群会话的
/// channel_id 污染成了某个 user_id，群名查不到、标题退化成「会话」。
/// 现象是冷启正确、收到一条消息后退化，极难定位。
#[test]
fn channel_id_prefers_conversation_over_message() {
    let hint = ConversationSyncRoutingHint {
        channel_id: "351949143293296640".to_string(),
        ..Default::default()
    };
    assert_eq!(
        merge_sync_summary_channel_id("351898438163496960", &hint),
        "351949143293296640",
        "消息里的 channel_id 覆盖了会话自身的群 ID"
    );

    // 会话没给出时才用消息兜底
    let empty = ConversationSyncRoutingHint::default();
    assert_eq!(
        merge_sync_summary_channel_id("from-msg", &empty),
        "from-msg"
    );
    assert_eq!(merge_sync_summary_channel_id("", &empty), "");
}

/// 会话类型必须以会话自身为准，不能被单条消息翻转。
///
/// 曾经是消息优先：一条 conversation_type 缺省的群消息，就让群会话在同步下发时
/// 被标成单聊，客户端据此把会话 ID 从 2A… 改写成 1A…，群名/成员/标题全部失效——
/// 而服务端 conversations 表里类型一直是对的。这属于失败开放：
/// 冗余副本（消息上的字段）压过了权威来源（会话）。
#[test]
fn conversation_type_prefers_conversation_over_message() {
    const SINGLE: i32 = 1;
    const GROUP: i32 = 2;

    // 群会话 + 一条类型缺省被填成单聊的消息 → 仍必须是群
    assert_eq!(
        merge_sync_summary_conversation_type(SINGLE, GROUP),
        GROUP,
        "单条消息把群会话翻成了单聊，客户端会据此改写会话 ID"
    );
    // 会话没给类型时，才用消息里的兜底
    assert_eq!(merge_sync_summary_conversation_type(GROUP, 0), GROUP);
    assert_eq!(merge_sync_summary_conversation_type(SINGLE, 0), SINGLE);
    // 两边都没有 → 保持未知，不臆断
    assert_eq!(merge_sync_summary_conversation_type(0, 0), 0);
}

#[derive(Default)]
struct MockInfra {
    bootstrap: ConversationBootstrapResponse,
    messages: Vec<Message>,
    message_head: crate::domain::ports::StorageConversationMessageHead,
    message_queries: Mutex<Vec<MessageQuery>>,
    events_page: crate::domain::ports::QueryEventsPage,
    updates: Mutex<Vec<UpdateCursorRequest>>,
    settings_updates: Mutex<Vec<UpdateConversationUserSettingsRequest>>,
    notification_settings_updates: Mutex<Vec<UpdateUserNotificationSettingsRequest>>,
    notification_settings_reads: Mutex<usize>,
    version_changes: Vec<crate::domain::ports::ConversationVersionChange>,
    read_access: Option<HashSet<(String, String, String)>>,
    detail_error: Option<ErrorCode>,
    detail_absent: bool,
    detail_queries: Mutex<Vec<(String, String, String)>>,
    head_queries: Mutex<Vec<String>>,
    batch_queries: Mutex<Vec<Vec<(String, i64)>>>,
    participant_requests: Mutex<Vec<ListConversationParticipantsRequest>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct MessageQuery {
    conversation_id: String,
    after_seq: i64,
    before_seq: i64,
    limit: i32,
    user_id: String,
}

impl ConversationSyncPort for MockInfra {
    async fn conversation_bootstrap(
        &self,
        _ctx: &Ctx,
        _req: ConversationBootstrapRequest,
    ) -> Result<ConversationBootstrapResponse, FlareError> {
        Ok(self.bootstrap.clone())
    }

    async fn update_sync_cursor(
        &self,
        _ctx: &Ctx,
        req: UpdateCursorRequest,
    ) -> Result<(), FlareError> {
        self.updates.lock().expect("updates lock").push(req);
        Ok(())
    }

    async fn conversation_detail(
        &self,
        ctx: &Ctx,
        req: flare_grpc_proto::conversation::GetConversationDetailRequest,
    ) -> Result<flare_grpc_proto::conversation::GetConversationDetailResponse, FlareError> {
        let key = (
            snapshot_tenant(ctx)?,
            ctx.user_id().unwrap_or_default().to_string(),
            req.conversation_id.clone(),
        );
        self.detail_queries
            .lock()
            .expect("detail queries lock")
            .push(key.clone());
        if let Some(code) = self.detail_error {
            return Err(ErrorBuilder::new(code, "detail dependency failure").build_error());
        }
        if self
            .read_access
            .as_ref()
            .is_some_and(|allowed| !allowed.contains(&key))
        {
            return Err(
                ErrorBuilder::new(ErrorCode::MessageNotFound, "conversation not found")
                    .build_error(),
            );
        }
        if self.detail_absent {
            return Ok(Default::default());
        }
        Ok(
            flare_grpc_proto::conversation::GetConversationDetailResponse {
                detail: Some(flare_proto::common::ConversationDetail {
                    conversation_id: req.conversation_id,
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
    }

    async fn list_conversation_participants(
        &self,
        _ctx: &Ctx,
        req: ListConversationParticipantsRequest,
    ) -> Result<flare_grpc_proto::conversation::ListConversationParticipantsResponse, FlareError>
    {
        self.participant_requests.lock().unwrap().push(req.clone());
        Ok(
            flare_grpc_proto::conversation::ListConversationParticipantsResponse {
                conversation_id: req.conversation_id,
                ..Default::default()
            },
        )
    }

    async fn update_conversation_user_settings(
        &self,
        _ctx: &Ctx,
        req: UpdateConversationUserSettingsRequest,
    ) -> Result<flare_grpc_proto::conversation::UpdateConversationUserSettingsResponse, FlareError>
    {
        self.settings_updates
            .lock()
            .expect("settings updates lock")
            .push(req.clone());
        Ok(
            flare_grpc_proto::conversation::UpdateConversationUserSettingsResponse {
                settings: Some(flare_proto::common::ConversationUserSettings {
                    is_pinned: req.is_pinned.unwrap_or_default(),
                    is_muted: req.is_muted.unwrap_or_default(),
                    is_archived: req.is_archived.unwrap_or_default(),
                    draft: req.draft.unwrap_or_default(),
                    settings_version: req.base_settings_version.saturating_add(1),
                    ..Default::default()
                }),
            },
        )
    }

    async fn create_conversation(
        &self,
        _ctx: &Ctx,
        _req: flare_grpc_proto::conversation::CreateConversationRequest,
    ) -> Result<flare_grpc_proto::conversation::CreateConversationResponse, FlareError> {
        Ok(flare_grpc_proto::conversation::CreateConversationResponse { conversation: None })
    }

    async fn get_user_notification_settings(
        &self,
        _ctx: &Ctx,
        _req: GetUserNotificationSettingsRequest,
    ) -> Result<flare_grpc_proto::conversation::GetUserNotificationSettingsResponse, FlareError>
    {
        *self
            .notification_settings_reads
            .lock()
            .expect("notification settings reads lock") += 1;
        Ok(
            flare_grpc_proto::conversation::GetUserNotificationSettingsResponse {
                settings: Some(flare_proto::common::UserNotificationSettings {
                    settings_version: 3,
                    ..Default::default()
                }),
            },
        )
    }

    async fn update_user_notification_settings(
        &self,
        _ctx: &Ctx,
        req: UpdateUserNotificationSettingsRequest,
    ) -> Result<flare_grpc_proto::conversation::UpdateUserNotificationSettingsResponse, FlareError>
    {
        self.notification_settings_updates
            .lock()
            .expect("notification settings updates lock")
            .push(req);
        Ok(
            flare_grpc_proto::conversation::UpdateUserNotificationSettingsResponse {
                settings: Some(flare_proto::common::UserNotificationSettings {
                    quiet_hours: req.quiet_hours,
                    preview: req.preview.unwrap_or_default(),
                    multi_device: req.multi_device.unwrap_or_default(),
                    settings_version: req.base_settings_version.saturating_add(1),
                }),
            },
        )
    }
}

impl StorageReadPort for MockInfra {
    async fn query_messages_by_seq(
        &self,
        _ctx: &Ctx,
        conversation_id: &str,
        after_seq: i64,
        before_seq: i64,
        limit: i32,
        user_id: &str,
    ) -> Result<(Vec<Message>, i64), FlareError> {
        self.message_queries
            .lock()
            .expect("message queries lock")
            .push(MessageQuery {
                conversation_id: conversation_id.to_string(),
                after_seq,
                before_seq,
                limit,
                user_id: user_id.to_string(),
            });
        let messages = self
            .messages
            .iter()
            .filter(|message| message.conversation_id == conversation_id)
            .filter(|message| message.conversation_seq as i64 > after_seq)
            .filter(|message| before_seq <= 0 || (message.conversation_seq as i64) < before_seq)
            .take(limit.max(0) as usize)
            .cloned()
            .collect::<Vec<_>>();
        let last_seq = messages
            .last()
            .map(|message| message.conversation_seq as i64)
            .unwrap_or(after_seq);
        Ok((messages, last_seq))
    }

    async fn get_conversation_message_head(
        &self,
        _ctx: &Ctx,
        conversation_id: &str,
    ) -> Result<crate::domain::ports::StorageConversationMessageHead, FlareError> {
        self.head_queries
            .lock()
            .expect("head queries lock")
            .push(conversation_id.to_string());
        Ok(self.message_head.clone())
    }

    /// 测试替身的批量窗口显式实现（生产语义见 Postgres/LATERAL）：
    /// 逐会话循环的成本与语义在 mock 层可见，而不是藏在 trait 默认实现后面。
    async fn query_conversations_message_windows(
        &self,
        ctx: &Ctx,
        targets: &[(String, i64)],
        per_conversation_limit: i32,
        newest_window: bool,
        user_id: &str,
    ) -> Result<Vec<(String, Vec<Message>, i64)>, FlareError> {
        self.batch_queries
            .lock()
            .expect("batch queries lock")
            .push(targets.to_vec());
        let mut windows = Vec::with_capacity(targets.len());
        for (conversation_id, after_seq) in targets {
            let after = if newest_window {
                // mock 消息量小：最新窗口用「总量减 limit」近似 tail 截断。
                let total = self
                    .messages
                    .iter()
                    .filter(|m| m.conversation_id == *conversation_id)
                    .count() as i64;
                (total - per_conversation_limit as i64).max(0)
            } else {
                *after_seq
            };
            let (messages, last_seq) = self
                .query_messages_by_seq(
                    ctx,
                    conversation_id,
                    after,
                    0,
                    per_conversation_limit,
                    user_id,
                )
                .await?;
            windows.push((conversation_id.clone(), messages, last_seq));
        }
        Ok(windows)
    }
}

impl ConversationEventReadPort for MockInfra {
    async fn query_events_page(
        &self,
        _ctx: &Ctx,
        _conversation_id: &str,
        _after_seq: i64,
        _before_seq: i64,
        _limit: i32,
        _event_types: &[i32],
        _include_deleted: bool,
    ) -> Result<crate::domain::ports::QueryEventsPage, FlareError> {
        Ok(self.events_page.clone())
    }
}

impl ConversationVersionIndexPort for MockInfra {
    async fn diff_known_conversation_versions(
        &self,
        _ctx: &Ctx,
        known: &[(String, u64)],
    ) -> Result<Vec<crate::domain::ports::ConversationVersionChange>, FlareError> {
        Ok(self
            .version_changes
            .iter()
            .filter(|change| {
                known
                    .iter()
                    .find(|(conversation_id, _)| conversation_id == &change.conversation_id)
                    .map(|(_, known_version)| change.version > *known_version)
                    .unwrap_or(false)
            })
            .cloned()
            .collect())
    }
}

fn ctx() -> Ctx {
    Arc::new(
        Context::root()
            .with_tenant_id("0")
            .with_user_id("22")
            .with_trace_id("test-trace"),
    )
}

fn sync_event(conversation_id: &str, seq: u64) -> flare_proto::common::Event {
    flare_proto::common::Event {
        conversation_id: conversation_id.to_string(),
        conversation_seq: seq,
        event_id: format!("{conversation_id}:{seq}"),
        ..Default::default()
    }
}

fn assert_no_sync_data_reads(infra: &MockInfra) {
    assert!(
        infra.head_queries.lock().unwrap().is_empty(),
        "unauthorized head oracle"
    );
    assert!(
        infra.message_queries.lock().unwrap().is_empty(),
        "unauthorized Reader query"
    );
    assert!(
        infra.batch_queries.lock().unwrap().is_empty(),
        "unauthorized batch Reader query"
    );
}

#[tokio::test]
async fn sync_read_authorization_denies_missing_and_nonmembers_before_head_or_reader() {
    for cid in ["protected-existing", "unknown"] {
        for before in [0, 10] {
            let infra = Arc::new(MockInfra {
                read_access: Some(HashSet::new()),
                ..Default::default()
            });
            let handler = SyncOrchestrationHandler::new(
                infra.clone(),
                Arc::new(MemorySyncCursorCache::new()),
            );
            let error = handler
                .single_conversation_sync(
                    &ctx(),
                    "22",
                    SingleConversationSync {
                        conversation_id: cid.into(),
                        before_conversation_seq: before,
                        limit: 20,
                        ..Default::default()
                    },
                )
                .await
                .expect_err("nonmember/missing must have one failure shape");
            assert_eq!(error.code(), Some(ErrorCode::PermissionDenied));
            assert_eq!(error.reason(), "conversation access denied");
            let status: tonic::Status = error.into();
            assert_eq!(status.code(), tonic::Code::PermissionDenied);
            assert_no_sync_data_reads(&infra);
            assert_eq!(infra.detail_queries.lock().unwrap().len(), 1);
        }
    }
}

/// The client's member list asks Conversation for the member scope: a member who hid the
/// conversation from their own list is still listed.
#[tokio::test]
async fn participant_sync_asks_for_the_member_scope() {
    let infra = Arc::new(MockInfra::default());
    let handler =
        SyncOrchestrationHandler::new(infra.clone(), Arc::new(MemorySyncCursorCache::new()));
    handler
        .conversation_participants_sync(
            &ctx(),
            ConversationParticipantsSync {
                conversation_id: "2AGROUP".into(),
                limit: 50,
                ..Default::default()
            },
        )
        .await
        .expect("participants");
    let requests = infra.participant_requests.lock().unwrap().clone();
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0].ext.get("members").map(String::as_str),
        Some("1")
    );
}

#[tokio::test]
async fn sync_read_authorization_binds_tenant_and_authenticated_user() {
    let infra = Arc::new(MockInfra {
        read_access: Some(HashSet::from([(
            "0".into(),
            "22".into(),
            "protected".into(),
        )])),
        ..Default::default()
    });
    let handler =
        SyncOrchestrationHandler::new(infra.clone(), Arc::new(MemorySyncCursorCache::new()));
    let foreign: Ctx = Arc::new(Context::root().with_tenant_id("other").with_user_id("22"));
    let error = handler
        .single_conversation_sync(
            &foreign,
            "22",
            SingleConversationSync {
                conversation_id: "protected".into(),
                ..Default::default()
            },
        )
        .await
        .expect_err("same user/ID in another tenant is not authorized");
    assert_eq!(error.code(), Some(ErrorCode::PermissionDenied));
    assert_eq!(
        infra.detail_queries.lock().unwrap().as_slice(),
        &[("other".into(), "22".into(), "protected".into())]
    );
    let error = handler
        .single_conversation_sync(
            &ctx(),
            "spoofed",
            SingleConversationSync {
                conversation_id: "protected".into(),
                ..Default::default()
            },
        )
        .await
        .expect_err("claimed user must match authenticated context");
    assert_eq!(error.code(), Some(ErrorCode::PermissionDenied));
    assert_eq!(
        infra.detail_queries.lock().unwrap().len(),
        1,
        "spoof must fail before dependency"
    );
    let missing_tenant: Ctx = Arc::new(Context::root().with_user_id("22"));
    assert!(
        handler
            .single_conversation_sync(
                &missing_tenant,
                "22",
                SingleConversationSync {
                    conversation_id: "protected".into(),
                    ..Default::default()
                }
            )
            .await
            .is_err()
    );
    assert_eq!(infra.detail_queries.lock().unwrap().len(), 1);
    assert_no_sync_data_reads(&infra);
}

#[tokio::test]
async fn sync_read_authorization_dependency_unavailable_is_not_permission_denied() {
    for code in [ErrorCode::ServiceUnavailable, ErrorCode::OperationTimeout] {
        let infra = Arc::new(MockInfra {
            detail_error: Some(code),
            ..Default::default()
        });
        let handler =
            SyncOrchestrationHandler::new(infra.clone(), Arc::new(MemorySyncCursorCache::new()));
        let error = handler
            .single_conversation_sync(
                &ctx(),
                "22",
                SingleConversationSync {
                    conversation_id: "protected".into(),
                    ..Default::default()
                },
            )
            .await
            .expect_err("dependency failure must stop data reads");
        assert_eq!(error.code(), Some(code));
        assert_no_sync_data_reads(&infra);
    }
    let infra = Arc::new(MockInfra {
        detail_absent: true,
        ..Default::default()
    });
    let handler =
        SyncOrchestrationHandler::new(infra.clone(), Arc::new(MemorySyncCursorCache::new()));
    let error = handler
        .single_conversation_sync(
            &ctx(),
            "22",
            SingleConversationSync {
                conversation_id: "protected".into(),
                ..Default::default()
            },
        )
        .await
        .expect_err("empty detail cannot grant access");
    assert_eq!(error.code(), Some(ErrorCode::PermissionDenied));
    assert_no_sync_data_reads(&infra);
}

#[tokio::test]
async fn sync_read_authorization_preserves_authorized_single_group_and_history_reads() {
    for cid in ["single", "group", "retained-history"] {
        let infra = Arc::new(MockInfra {
            read_access: Some(HashSet::from([("0".into(), "22".into(), cid.into())])),
            messages: vec![Message {
                conversation_id: cid.into(),
                conversation_seq: 1,
                ..Default::default()
            }],
            message_head: crate::domain::ports::StorageConversationMessageHead {
                max_seq: 1,
                ..Default::default()
            },
            ..Default::default()
        });
        let handler =
            SyncOrchestrationHandler::new(infra.clone(), Arc::new(MemorySyncCursorCache::new()));
        let page = handler
            .single_conversation_sync(
                &ctx(),
                "22",
                SingleConversationSync {
                    conversation_id: cid.into(),
                    limit: 20,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(page.items.len(), 1);
        assert_eq!(page.max_conversation_seq, 1);
        assert_eq!(
            infra.head_queries.lock().unwrap().as_slice(),
            &[cid.to_string()]
        );
        assert_eq!(infra.message_queries.lock().unwrap()[0].user_id, "22");
    }
}

#[tokio::test]
async fn sync_read_authorization_rejects_entire_mixed_batch_before_any_data_read() {
    let infra = Arc::new(MockInfra {
        read_access: Some(HashSet::from([("0".into(), "22".into(), "allowed".into())])),
        ..Default::default()
    });
    let handler =
        SyncOrchestrationHandler::new(infra.clone(), Arc::new(MemorySyncCursorCache::new()));
    let error = handler
        .multi_conversation_sync(
            &ctx(),
            "22",
            MultiConversationSync {
                conversation_ids: vec!["allowed".into(), "protected".into()],
                ..Default::default()
            },
        )
        .await
        .expect_err("one denied target rejects the batch before Reader");
    assert_eq!(error.code(), Some(ErrorCode::PermissionDenied));
    assert_no_sync_data_reads(&infra);
}

#[tokio::test]
async fn sync_read_authorization_batch_cardinality_and_duplicates_fail_before_dependencies() {
    for conversation_ids in [
        (0..=MAX_MULTI_SYNC_CONVERSATIONS)
            .map(|n| format!("c{n}"))
            .collect(),
        vec!["group".into(), "group".into()],
    ] {
        let infra = Arc::new(MockInfra::default());
        let handler =
            SyncOrchestrationHandler::new(infra.clone(), Arc::new(MemorySyncCursorCache::new()));
        let error = handler
            .multi_conversation_sync(
                &ctx(),
                "22",
                MultiConversationSync {
                    conversation_ids,
                    ..Default::default()
                },
            )
            .await
            .expect_err("invalid cardinality/duplicate batch must fail before dependencies");
        assert_eq!(error.code(), Some(ErrorCode::InvalidParameter));
        assert!(infra.detail_queries.lock().unwrap().is_empty());
        assert_no_sync_data_reads(&infra);
    }
}

#[tokio::test]
async fn sync_read_authorization_batch_accepts_exactly_one_hundred_unique_ids() {
    let conversation_ids: Vec<String> = (0..MAX_MULTI_SYNC_CONVERSATIONS)
        .map(|n| format!("c{n}"))
        .collect();
    let infra = Arc::new(MockInfra {
        read_access: Some(
            conversation_ids
                .iter()
                .map(|cid| ("0".into(), "22".into(), cid.clone()))
                .collect(),
        ),
        ..Default::default()
    });
    let handler =
        SyncOrchestrationHandler::new(infra.clone(), Arc::new(MemorySyncCursorCache::new()));
    let page = handler
        .multi_conversation_sync(
            &ctx(),
            "22",
            MultiConversationSync {
                conversation_ids,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(page.slices.len(), MAX_MULTI_SYNC_CONVERSATIONS);
    assert_eq!(
        infra.detail_queries.lock().unwrap().len(),
        MAX_MULTI_SYNC_CONVERSATIONS
    );
    assert_eq!(infra.batch_queries.lock().unwrap().len(), 1);
    assert_eq!(
        infra.batch_queries.lock().unwrap()[0].len(),
        MAX_MULTI_SYNC_CONVERSATIONS
    );
}

#[tokio::test]
async fn sync_read_authorization_authorized_batch_skips_virtual_inbox_storage() {
    let infra = Arc::new(MockInfra {
        read_access: Some(HashSet::from([("0".into(), "22".into(), "group".into())])),
        messages: vec![Message {
            conversation_id: "group".into(),
            conversation_seq: 1,
            ..Default::default()
        }],
        message_head: crate::domain::ports::StorageConversationMessageHead {
            max_seq: 1,
            ..Default::default()
        },
        ..Default::default()
    });
    let handler =
        SyncOrchestrationHandler::new(infra.clone(), Arc::new(MemorySyncCursorCache::new()));
    let page = handler
        .multi_conversation_sync(
            &ctx(),
            "22",
            MultiConversationSync {
                conversation_ids: vec!["inbox:22".into(), "group".into()],
                limit_per_conversation: 20,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(page.slices.len(), 2);
    let group = page
        .slices
        .iter()
        .find(|slice| slice.conversation_id == "group")
        .unwrap();
    assert_eq!(group.items.len(), 1);
    assert_eq!(group.max_conversation_seq, 1);
    let inbox = page
        .slices
        .iter()
        .find(|slice| slice.conversation_id == "inbox:22")
        .unwrap();
    assert!(inbox.items.is_empty());
    assert_eq!(inbox.max_conversation_seq, 0);
    assert_eq!(
        infra.batch_queries.lock().unwrap().as_slice(),
        &[vec![("group".into(), 0)]]
    );
    assert_eq!(
        infra.head_queries.lock().unwrap().as_slice(),
        &["group".to_string()]
    );
    assert_eq!(
        infra.detail_queries.lock().unwrap().as_slice(),
        &[("0".into(), "22".into(), "group".into())]
    );
    assert_eq!(
        infra.message_queries.lock().unwrap()[0].conversation_id,
        "group"
    );
}

#[tokio::test]
async fn sync_read_authorization_virtual_inbox_is_owner_only_without_physical_reads() {
    let infra = Arc::new(MockInfra {
        read_access: Some(HashSet::new()),
        ..Default::default()
    });
    let handler =
        SyncOrchestrationHandler::new(infra.clone(), Arc::new(MemorySyncCursorCache::new()));
    let own = handler
        .single_conversation_sync(
            &ctx(),
            "22",
            SingleConversationSync {
                conversation_id: "inbox:22".into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert!(own.items.is_empty());
    assert_eq!(own.max_conversation_seq, 0);
    let batch = handler
        .multi_conversation_sync(
            &ctx(),
            "22",
            MultiConversationSync {
                conversation_ids: vec!["inbox:22".into()],
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(batch.slices.len(), 1);
    assert_eq!(batch.slices[0].max_conversation_seq, 0);
    for cid in ["inbox:other", "inbox:", "inbox: 22"] {
        let error = handler
            .single_conversation_sync(
                &ctx(),
                "22",
                SingleConversationSync {
                    conversation_id: cid.into(),
                    ..Default::default()
                },
            )
            .await
            .expect_err("foreign/malformed inbox denied");
        assert_eq!(error.code(), Some(ErrorCode::PermissionDenied));
    }
    assert!(
        infra.detail_queries.lock().unwrap().is_empty(),
        "virtual inbox has no participants"
    );
    assert_no_sync_data_reads(&infra);
}

#[tokio::test]
async fn single_conversation_cold_start_returns_sparse_tail_message() {
    let infra = Arc::new(MockInfra {
        messages: vec![Message {
            server_id: "m-tail".to_string(),
            conversation_id: "c1".to_string(),
            conversation_seq: 1_211_546,
            ..Default::default()
        }],
        message_head: crate::domain::ports::StorageConversationMessageHead {
            max_seq: 1_211_546,
            last_message_id: "m-tail".to_string(),
            ..Default::default()
        },
        ..Default::default()
    });
    let handler =
        SyncOrchestrationHandler::new(infra.clone(), Arc::new(MemorySyncCursorCache::new()));

    let response = handler
        .single_conversation_sync(
            &ctx(),
            "22",
            SingleConversationSync {
                conversation_id: "c1".to_string(),
                after_conversation_seq: 0,
                limit: 200,
                ..Default::default()
            },
        )
        .await
        .expect("single conversation sync");

    assert_eq!(response.max_conversation_seq, 1_211_546);
    assert_eq!(response.items.len(), 1);
    assert_eq!(response.items[0].conversation_seq, 1_211_546);
    assert!(matches!(
        response.items[0].payload,
        Some(SyncSlicePayload::Message(_))
    ));
    let queries = infra.message_queries.lock().expect("message queries lock");
    assert_eq!(queries.len(), 1);
    assert_eq!(queries[0].after_seq, 1_211_346);
    assert_eq!(queries[0].limit, 201);
}

#[test]
fn cold_start_tail_after_seq_requires_blank_initial_cursor() {
    assert_eq!(cold_start_tail_after_seq(0, "", 1_000, 200), Some(800));
    assert_eq!(cold_start_tail_after_seq(0, "seq:200", 1_000, 200), None);
    assert_eq!(cold_start_tail_after_seq(20, "", 1_000, 200), None);
    assert_eq!(cold_start_tail_after_seq(0, "", 199, 200), None);
}

#[test]
fn event_replay_gap_detection_requires_contiguous_unfiltered_events() {
    assert_eq!(
        detect_event_replay_gap(1, &[sync_event("c1", 2), sync_event("c1", 3)]),
        None
    );
    assert_eq!(
        detect_event_replay_gap(1, &[sync_event("c1", 3), sync_event("c1", 4)]),
        Some(EventReplayGap {
            expected_seq: 2,
            observed_seq: 3,
        })
    );
}

#[tokio::test]
async fn query_events_sync_returns_stale_context_on_event_gap() {
    let infra = Arc::new(MockInfra {
        events_page: crate::domain::ports::QueryEventsPage {
            events: vec![sync_event("c1", 3), sync_event("c1", 4)],
            last_seq: 4,
            has_more: false,
            next_cursor: "evt:4".to_string(),
        },
        ..Default::default()
    });
    let handler =
        SyncOrchestrationHandler::new(infra.clone(), Arc::new(MemorySyncCursorCache::new()));

    let response = handler
        .query_events_sync(
            &ctx(),
            "22",
            QueryEventsSync {
                conversation_id: "c1".to_string(),
                after_conversation_seq: 1,
                limit: 100,
                replay_preset: EventReplayPreset::AllPersisted as i32,
                ..Default::default()
            },
        )
        .await
        .expect("query events sync");

    let stale = response.stale.expect("gap should return stale context");
    assert_eq!(stale.conversation_id, "c1");
    assert_eq!(stale.client_reported_conversation_seq, 1);
    assert_eq!(stale.server_earliest_available_conversation_seq, 3);
    assert_eq!(
        stale.recommended_action,
        SyncRecoveryHint::ResyncConversation as i32
    );
    let hints = response.hints.expect("gap should return recovery hints");
    assert_eq!(
        hints.recovery_hint,
        SyncRecoveryHint::ResyncConversation as i32
    );
    assert_eq!(hints.server_replay_max_conversation_seq, 4);
    assert!(
        response
            .envelope
            .expect("gap response still carries empty envelope")
            .events
            .is_empty()
    );
}

#[tokio::test]
async fn conversation_user_settings_sync_forwards_to_conversation_port() {
    let infra = Arc::new(MockInfra::default());
    let handler =
        SyncOrchestrationHandler::new(infra.clone(), Arc::new(MemorySyncCursorCache::new()));

    let response = handler
        .execute_sync(
            &ctx(),
            "22",
            flare_proto::common::Sync {
                device_id: "device-a".to_string(),
                payload: Some(SyncPayload::ConversationUserSettings(
                    ConversationUserSettingsSync {
                        conversation_id: "c1".to_string(),
                        is_pinned: Some(true),
                        is_muted: Some(false),
                        is_archived: Some(true),
                        draft: Some("draft text".to_string()),
                        base_settings_version: 7,
                        clear_history_through_seq: Some(42),
                        notify_all: Some(true),
                    },
                )),
            },
        )
        .await
        .expect("conversation user settings sync");

    let Some(SyncResPayload::ConversationUserSettings(res)) = response.payload else {
        panic!("expected conversation user settings response");
    };
    let settings = res.settings.expect("settings");
    assert!(settings.is_pinned);
    assert!(!settings.is_muted);
    assert!(settings.is_archived);
    assert_eq!(settings.draft, "draft text");
    assert_eq!(settings.settings_version, 8);

    let updates = infra
        .settings_updates
        .lock()
        .expect("settings updates lock");
    assert_eq!(updates.len(), 1);
    assert_eq!(updates[0].conversation_id, "c1");
    assert_eq!(updates[0].base_settings_version, 7);
    assert_eq!(updates[0].clear_history_through_seq, Some(42));
    assert_eq!(updates[0].notify_all, Some(true));
}

#[tokio::test]
async fn user_notification_settings_sync_forwards_to_conversation_port() {
    let infra = Arc::new(MockInfra::default());
    let handler =
        SyncOrchestrationHandler::new(infra.clone(), Arc::new(MemorySyncCursorCache::new()));
    let quiet = flare_proto::common::QuietHours {
        start_minute: 22 * 60,
        end_minute: 7 * 60,
        weekdays: 0,
        allow_mentions: true,
    };

    let response = handler
        .execute_sync(
            &ctx(),
            "22",
            flare_proto::common::Sync {
                device_id: "device-a".to_string(),
                payload: Some(SyncPayload::UserNotificationSettings(
                    UserNotificationSettingsSync {
                        quiet_hours: Some(quiet),
                        clear_quiet_hours: false,
                        preview: Some(flare_proto::common::NotificationPreview::Hidden as i32),
                        multi_device: None,
                        base_settings_version: 4,
                    },
                )),
            },
        )
        .await
        .expect("user notification settings sync");

    let Some(SyncResPayload::UserNotificationSettings(res)) = response.payload else {
        panic!("expected user notification settings response");
    };
    let settings = res.settings.expect("settings");
    assert_eq!(settings.quiet_hours, Some(quiet));
    assert_eq!(
        settings.preview,
        flare_proto::common::NotificationPreview::Hidden as i32
    );
    assert_eq!(settings.settings_version, 5);

    let updates = infra
        .notification_settings_updates
        .lock()
        .expect("notification settings updates lock");
    assert_eq!(updates.len(), 1);
    assert_eq!(updates[0].quiet_hours, Some(quiet));
    assert!(!updates[0].clear_quiet_hours);
    assert_eq!(updates[0].multi_device, None);
    assert_eq!(updates[0].base_settings_version, 4);
}

#[tokio::test]
async fn get_user_notification_settings_sync_reads_through_the_conversation_port() {
    let infra = Arc::new(MockInfra::default());
    let handler =
        SyncOrchestrationHandler::new(infra.clone(), Arc::new(MemorySyncCursorCache::new()));

    let response = handler
        .execute_sync(
            &ctx(),
            "22",
            flare_proto::common::Sync {
                device_id: "device-a".to_string(),
                payload: Some(SyncPayload::GetUserNotificationSettings(
                    GetUserNotificationSettingsSync {},
                )),
            },
        )
        .await
        .expect("get user notification settings sync");

    let Some(SyncResPayload::GetUserNotificationSettings(res)) = response.payload else {
        panic!("expected get user notification settings response");
    };
    assert_eq!(res.settings.expect("settings").settings_version, 3);
    assert_eq!(
        *infra
            .notification_settings_reads
            .lock()
            .expect("notification settings reads lock"),
        1
    );
}

#[test]
fn normalize_read_seq_preserves_participant_cursor_when_unread_zero() {
    assert_eq!(normalize_participant_read_seq(100, 0, 80), 80);
    assert_eq!(normalize_participant_read_seq(100, 1, 99), 99);
}

#[test]
fn snapshot_summary_uses_authoritative_peer_read_seq_hint() {
    let mut message = Message {
        server_id: "m1".to_string(),
        conversation_seq: 10,
        ..Default::default()
    };
    message
        .attributes
        .insert("peer_read_seq".to_string(), "999999".to_string());
    let item = SnapshotConversationRow {
        conversation_id: "c1".to_string(),
        messages: vec![message],
        last_conversation_seq: 10,
        ..Default::default()
    };
    let hint = ConversationSyncRoutingHint {
        peer_read_seq: 3,
        ..Default::default()
    };

    let summary = snapshot_row_to_summary(&item, &hint);

    assert_eq!(
        summary.attributes.get("peer_read_seq").map(String::as_str),
        Some("3")
    );
}

#[test]
fn snapshot_summary_member_count_falls_back_to_participant_version() {
    // 冷启摘要的 ext 来自最新消息 attributes，不含 member_count → 旧代码恒 0，
    // 客户端会兜底成截断预览长度(如 10)，十万群显示成"10 位成员"。
    // participant_version 由仓储层置为真实成员数，作权威兜底。
    let item = SnapshotConversationRow {
        conversation_id: "2Abiggroup".to_string(),
        last_conversation_seq: 5,
        ..Default::default()
    };
    let hint = ConversationSyncRoutingHint {
        participant_version: 100_000,
        member_preview: vec![ConversationParticipant::default(); 10],
        ..Default::default()
    };

    let summary = snapshot_row_to_summary(&item, &hint);

    assert_eq!(summary.member_count, 100_000);
}

#[test]
fn snapshot_summary_member_count_prefers_explicit_ext_over_participant_version() {
    let mut message = Message {
        server_id: "m1".to_string(),
        conversation_seq: 10,
        ..Default::default()
    };
    message
        .attributes
        .insert("member_count".to_string(), "42".to_string());
    let item = SnapshotConversationRow {
        conversation_id: "2Agroup".to_string(),
        messages: vec![message],
        last_conversation_seq: 10,
        ..Default::default()
    };
    let hint = ConversationSyncRoutingHint {
        participant_version: 100_000,
        ..Default::default()
    };

    let summary = snapshot_row_to_summary(&item, &hint);

    assert_eq!(summary.member_count, 42);
}

#[test]
fn snapshot_summary_single_chat_channel_uses_bootstrap_peer_hint() {
    let message = Message {
        server_id: "m1".to_string(),
        conversation_seq: 10,
        conversation_type: flare_proto::common::ConversationType::Single as i32,
        channel_id: "22".to_string(),
        ..Default::default()
    };
    let item = SnapshotConversationRow {
        conversation_id: "c1".to_string(),
        messages: vec![message],
        last_conversation_seq: 10,
        ..Default::default()
    };
    let hint = ConversationSyncRoutingHint {
        channel_id: "flare1".to_string(),
        conversation_type: flare_proto::common::ConversationType::Single as i32,
        ..Default::default()
    };

    let summary = snapshot_row_to_summary(&item, &hint);

    assert_eq!(summary.channel_id, "flare1");
}

#[test]
fn conversation_summary_type_parser_accepts_only_canonical_names() {
    assert_eq!(
        conversation_type_from_summary("single"),
        flare_proto::common::ConversationType::Single as i32
    );
    assert_eq!(
        conversation_type_from_summary("channel"),
        flare_proto::common::ConversationType::Channel as i32
    );
    assert_eq!(
        conversation_type_from_summary("1"),
        flare_proto::common::ConversationType::Unspecified as i32
    );
    assert_eq!(
        conversation_type_from_summary("conversation_type_single"),
        flare_proto::common::ConversationType::Unspecified as i32
    );
}

#[test]
fn snapshot_summary_emits_canonical_conversation_type_name() {
    let message = Message {
        server_id: "m1".to_string(),
        conversation_seq: 10,
        conversation_type: flare_proto::common::ConversationType::Single as i32,
        ..Default::default()
    };
    let item = SnapshotConversationRow {
        conversation_id: "c1".to_string(),
        messages: vec![message],
        last_conversation_seq: 10,
        ..Default::default()
    };

    let summary = snapshot_row_to_summary(&item, &ConversationSyncRoutingHint::default());

    assert_eq!(summary.conversation_type, "single");
}

#[test]
fn snapshot_summary_uses_latest_visible_message_after_global_delete() {
    let visible = Message {
        server_id: "visible".into(),
        conversation_seq: 10,
        attributes: HashMap::from([("text_preview".into(), "kept message".into())]),
        ..Default::default()
    };
    let hidden = Message {
        server_id: "hidden".into(),
        conversation_seq: 11,
        attributes: HashMap::from([
            ("__sync_skip".into(), "visibility_filtered".into()),
            ("text_preview".into(), "deleted message".into()),
        ]),
        ..Default::default()
    };
    let item = SnapshotConversationRow {
        conversation_id: "2A_group".into(),
        messages: vec![visible, hidden],
        last_conversation_seq: 11,
        ..Default::default()
    };

    let summary = snapshot_row_to_summary(&item, &ConversationSyncRoutingHint::default());
    let last = summary.last_message.unwrap();
    assert_eq!(last.message_id, "visible");
    assert_eq!(last.text, "kept message");
    assert_eq!(summary.max_conversation_seq, 11);
}

/// 冷启 bundle 的摘要由路由提示重建：本人的「仅 @我」与「全部消息通知」都要原样带出，
/// 否则冷启后的会话行与会话列表同步给的行不一致。
#[test]
fn snapshot_summary_carries_the_users_notification_settings() {
    let item = SnapshotConversationRow {
        conversation_id: "c1".to_string(),
        last_conversation_seq: 10,
        ..Default::default()
    };
    let hint = ConversationSyncRoutingHint {
        is_mention_only: Some(false),
        notify_all: Some(true),
        ..Default::default()
    };
    let summary = snapshot_row_to_summary(&item, &hint);
    assert_eq!(summary.is_mention_only, Some(false));
    assert_eq!(summary.notify_all, Some(true));

    let older_server = snapshot_row_to_summary(&item, &ConversationSyncRoutingHint::default());
    assert_eq!(older_server.is_mention_only, None);
    assert_eq!(older_server.notify_all, None);
}

#[test]
fn snapshot_summary_drops_impossible_peer_read_seq_hint() {
    let item = SnapshotConversationRow {
        conversation_id: "c1".to_string(),
        last_conversation_seq: 10,
        ..Default::default()
    };
    let hint = ConversationSyncRoutingHint {
        peer_read_seq: 11,
        ..Default::default()
    };

    let summary = snapshot_row_to_summary(&item, &hint);

    assert_eq!(
        summary.attributes.get("peer_read_seq").map(String::as_str),
        Some("0")
    );
}

#[tokio::test]
async fn conversations_sync_uses_participant_last_read_seq() {
    let infra = Arc::new(MockInfra {
        bootstrap: ConversationBootstrapResponse {
            conversations: vec![ConversationSummary {
                conversation_id: "c1".to_string(),
                max_conversation_seq: 100,
                unread_count: 39,
                last_read_seq: 99,
                updated_at: 1_000,
                is_mention_only: Some(false),
                notify_all: Some(true),
                ..Default::default()
            }],
            ..Default::default()
        },
        ..Default::default()
    });
    let handler = SyncOrchestrationHandler::new(infra, Arc::new(MemorySyncCursorCache::new()));

    let response = handler
        .conversations_sync(
            &ctx(),
            "22",
            ConversationsSync {
                limit: 100,
                ..Default::default()
            },
        )
        .await
        .expect("conversations sync");

    assert_eq!(response.conversations.len(), 1);
    assert_eq!(response.conversations[0].last_read_seq, 99);
    assert_eq!(response.conversations[0].unread_count, 39);
    // 本人的通知设置从会话摘要原样带到同步结果。
    assert_eq!(response.conversations[0].is_mention_only, Some(false));
    assert_eq!(response.conversations[0].notify_all, Some(true));
}

#[tokio::test]
async fn conversations_sync_drops_invalid_and_internal_conversation_ids() {
    let infra = Arc::new(MockInfra {
        bootstrap: ConversationBootstrapResponse {
            conversations: vec![
                ConversationSummary {
                    conversation_id: String::new(),
                    max_conversation_seq: 100,
                    updated_at: 3_000,
                    ..Default::default()
                },
                ConversationSummary {
                    conversation_id: "inbox:internal".to_string(),
                    max_conversation_seq: 100,
                    updated_at: 2_000,
                    ..Default::default()
                },
                ConversationSummary {
                    conversation_id: "c1".to_string(),
                    max_conversation_seq: 100,
                    updated_at: 1_000,
                    ..Default::default()
                },
            ],
            ..Default::default()
        },
        ..Default::default()
    });
    let handler = SyncOrchestrationHandler::new(infra, Arc::new(MemorySyncCursorCache::new()));

    let response = handler
        .conversations_sync(
            &ctx(),
            "22",
            ConversationsSync {
                limit: 100,
                ..Default::default()
            },
        )
        .await
        .expect("conversations sync");

    assert_eq!(response.conversations.len(), 1);
    assert_eq!(response.conversations[0].conversation_id, "c1");
}

#[tokio::test]
async fn conversations_sync_echoes_client_cursor_when_no_changes() {
    let infra = Arc::new(MockInfra {
        bootstrap: ConversationBootstrapResponse {
            conversations: vec![ConversationSummary {
                conversation_id: "c1".to_string(),
                max_conversation_seq: 10,
                updated_at: 1_000,
                ..Default::default()
            }],
            ..Default::default()
        },
        ..Default::default()
    });
    let handler = SyncOrchestrationHandler::new(infra, Arc::new(MemorySyncCursorCache::new()));

    let response = handler
        .conversations_sync(
            &ctx(),
            "22",
            ConversationsSync {
                cursor: build_snapshot_cursor(2_000, ""),
                limit: 100,
                ..Default::default()
            },
        )
        .await
        .expect("conversations sync");

    assert!(response.conversations.is_empty());
    assert_eq!(response.next_cursor, build_snapshot_cursor(2_000, ""));
    assert!(!response.has_more);
}

#[tokio::test]
async fn get_sync_cursor_returns_participant_last_read_seq() {
    let mut server_cursor_map = HashMap::new();
    server_cursor_map.insert("c1".to_string(), 100);
    let infra = Arc::new(MockInfra {
        bootstrap: ConversationBootstrapResponse {
            conversations: vec![ConversationSummary {
                conversation_id: "c1".to_string(),
                max_conversation_seq: 100,
                unread_count: 1,
                last_read_seq: 99,
                updated_at: 1_000,
                ..Default::default()
            }],
            server_cursor_map,
            ..Default::default()
        },
        ..Default::default()
    });
    let handler = SyncOrchestrationHandler::new(infra, Arc::new(MemorySyncCursorCache::new()));

    let response = handler
        .get_sync_cursor_sync(
            &ctx(),
            "22",
            GetSyncCursorSync {
                device_id: "sdk-22".to_string(),
                conversation_id: "c1".to_string(),
                ..Default::default()
            },
        )
        .await
        .expect("get cursor");

    let cursor = response.cursor.expect("cursor");
    assert_eq!(cursor.conversation_id, "c1");
    assert_eq!(cursor.last_conversation_seq, 100);
    assert_eq!(cursor.last_read_seq, 99);
}

#[tokio::test]
async fn get_sync_cursor_falls_back_to_persistent_bootstrap_cursor() {
    let mut server_cursor_map = HashMap::new();
    server_cursor_map.insert("__conversations__".to_string(), 1_778_673_857_000);
    let infra = Arc::new(MockInfra {
        bootstrap: ConversationBootstrapResponse {
            server_cursor_map,
            ..Default::default()
        },
        ..Default::default()
    });
    let handler = SyncOrchestrationHandler::new(infra, Arc::new(MemorySyncCursorCache::new()));

    let response = handler
        .get_sync_cursor_sync(
            &ctx(),
            "22",
            GetSyncCursorSync {
                device_id: "sdk-22-9357".to_string(),
                conversation_id: "__conversations__".to_string(),
                ..Default::default()
            },
        )
        .await
        .expect("get cursor");

    let cursor = response.cursor.expect("cursor");
    assert_eq!(cursor.conversation_id, "__conversations__");
    assert_eq!(cursor.last_conversation_seq, 1_778_673_857_000);
}

#[tokio::test]
async fn get_sync_cursor_returns_conversation_version_hints() {
    let mut server_cursor_map = HashMap::new();
    server_cursor_map.insert("c1".to_string(), 100);
    let infra = Arc::new(MockInfra {
        bootstrap: ConversationBootstrapResponse {
            conversations: vec![ConversationSummary {
                conversation_id: "c1".to_string(),
                max_conversation_seq: 100,
                updated_at: 1_000,
                ..Default::default()
            }],
            server_cursor_map,
            ..Default::default()
        },
        version_changes: vec![crate::domain::ports::ConversationVersionChange {
            conversation_id: "c-large".to_string(),
            version: 7,
            max_conversation_seq: 900,
            updated_at_ms: 1_700,
        }],
        ..Default::default()
    });
    let handler = SyncOrchestrationHandler::new(infra, Arc::new(MemorySyncCursorCache::new()));

    let response = handler
        .get_sync_cursor_sync(
            &ctx(),
            "22",
            GetSyncCursorSync {
                device_id: "sdk-22".to_string(),
                conversation_id: "c1".to_string(),
                known_conversation_versions: vec![ConversationVersion {
                    conversation_id: "c-large".to_string(),
                    version: 6,
                    ..Default::default()
                }],
            },
        )
        .await
        .expect("get cursor");

    let hints = response.hints.expect("version hints");
    assert_eq!(hints.conversation_versions.len(), 1);
    assert_eq!(hints.conversation_versions[0].conversation_id, "c-large");
    assert_eq!(hints.conversation_versions[0].version, 7);
    assert_eq!(hints.conversation_versions[0].max_conversation_seq, 900);
    assert_eq!(hints.conversation_versions[0].updated_at, 1_700);
}

#[tokio::test]
async fn update_sync_cursor_persists_cursor_and_updates_cache() {
    let infra = Arc::new(MockInfra::default());
    let cache = Arc::new(MemorySyncCursorCache::new());
    let handler = SyncOrchestrationHandler::new(infra.clone(), cache.clone());

    let response = handler
        .update_sync_cursor_sync(
            &ctx(),
            "22",
            UpdateSyncCursorSync {
                cursor: Some(MultiDeviceCursor {
                    device_id: "sdk-22".to_string(),
                    conversation_id: "c1".to_string(),
                    last_conversation_seq: 42,
                    last_sync_at: 1_000,
                    last_read_seq: 40,
                    last_message_seq: 42,
                }),
            },
        )
        .await
        .expect("update cursor");

    let cursor = response.cursor.expect("cursor");
    assert_eq!(cursor.conversation_id, "c1");
    assert_eq!(cursor.last_conversation_seq, 42);
    assert_eq!(cursor.last_read_seq, 40);
    assert_eq!(cursor.last_message_seq, 42);

    {
        let updates = infra.updates.lock().expect("updates lock");
        assert_eq!(updates.len(), 1);
        assert_eq!(updates[0].conversation_id, "c1");
        assert_eq!(updates[0].sync_seq, 42);
        assert_eq!(updates[0].device_id, "sdk-22");
    }

    let cached = cache.get("22", "c1").await.expect("cached cursor");
    assert_eq!(cached.last_conversation_seq, 42);
    assert_eq!(cached.last_read_seq, 40);
}

#[tokio::test]
async fn update_sync_cursor_keeps_high_water_for_stale_device_report() {
    let infra = Arc::new(MockInfra::default());
    let cache = Arc::new(MemorySyncCursorCache::new());
    cache
        .put(
            "22",
            MultiDeviceCursor {
                device_id: "sdk-new".to_string(),
                conversation_id: "c1".to_string(),
                last_conversation_seq: 120,
                last_sync_at: 2_000,
                last_read_seq: 118,
                last_message_seq: 121,
            },
        )
        .await;
    let handler = SyncOrchestrationHandler::new(infra.clone(), cache.clone());

    let response = handler
        .update_sync_cursor_sync(
            &ctx(),
            "22",
            UpdateSyncCursorSync {
                cursor: Some(MultiDeviceCursor {
                    device_id: "sdk-old".to_string(),
                    conversation_id: "c1".to_string(),
                    last_conversation_seq: 90,
                    last_sync_at: 1_000,
                    last_read_seq: 80,
                    last_message_seq: 91,
                }),
            },
        )
        .await
        .expect("update cursor");

    let cursor = response.cursor.expect("cursor");
    assert_eq!(cursor.last_conversation_seq, 120);
    assert_eq!(cursor.last_read_seq, 118);
    assert_eq!(cursor.last_message_seq, 121);
    assert_eq!(cursor.last_sync_at, 2_000);

    {
        let updates = infra.updates.lock().expect("updates lock");
        assert_eq!(updates.len(), 1);
        assert_eq!(updates[0].conversation_id, "c1");
        assert_eq!(updates[0].sync_seq, 120);
    }

    let cached = cache.get("22", "c1").await.expect("cached cursor");
    assert_eq!(cached.last_conversation_seq, 120);
    assert_eq!(cached.last_read_seq, 118);
    assert_eq!(cached.last_message_seq, 121);
    assert_eq!(cached.last_sync_at, 2_000);
}

#[test]
fn message_preview_derives_text_from_content_when_attribute_missing() {
    use flare_proto::common::{
        ImageContent, MessageContent, TextContent, message_content::Content,
    };

    // 无 text_preview 属性 → 从 content 取正文(修复会话列表恒显'暂无消息')。
    let mut text_msg = Message {
        server_id: "s1".to_string(),
        sender_id: "u1".to_string(),
        message_type: 1,
        ..Default::default()
    };
    text_msg.content = Some(MessageContent {
        content: Some(Content::Text(TextContent {
            text: "hello list".to_string(),
            mentions: vec![],
        })),
    });
    assert_eq!(
        message_preview(Some(&text_msg), 123).unwrap().text,
        "hello list"
    );

    // 媒体 → 占位标签。
    let image_msg = Message {
        content: Some(MessageContent {
            content: Some(Content::Image(ImageContent::default())),
        }),
        ..Default::default()
    };
    assert_eq!(message_preview(Some(&image_msg), 1).unwrap().text, "[图片]");

    // attributes["text_preview"] 优先于 content。
    let mut attr_msg = Message::default();
    attr_msg
        .attributes
        .insert("text_preview".to_string(), "attr wins".to_string());
    attr_msg.content = Some(MessageContent {
        content: Some(Content::Text(TextContent {
            text: "ignored".to_string(),
            mentions: vec![],
        })),
    });
    assert_eq!(
        message_preview(Some(&attr_msg), 1).unwrap().text,
        "attr wins"
    );
}
