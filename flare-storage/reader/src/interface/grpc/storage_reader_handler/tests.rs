use super::*;
use flare_im_server_runtime::Context;
use std::sync::Arc;

#[test]
fn historical_group_notice_never_exposes_another_recipient() {
    use flare_proto::common::{
        ConversationType, MessageContent, SystemContent, message_content::Content,
    };
    let message = flare_proto::Message {
        sender_id: "member-b".into(),
        server_id: "m42".into(),
        conversation_type: ConversationType::Group as i32,
        content: Some(MessageContent {
            content: Some(Content::System(SystemContent {
                event_kind: "group.member_joined".into(),
                body: "member-b joined".into(),
                attributes: [
                    ("group_id".into(), "g1".into()),
                    ("user_id".into(), "member-b".into()),
                    (
                        GROUP_NOTICE_AUDIENCE.into(),
                        r#"["member-a","member-b"]"#.into(),
                    ),
                ]
                .into(),
                ..Default::default()
            })),
        }),
        ..Default::default()
    };
    assert_eq!(group_notice_channel(&message), Some("g1"));
    let mut restricted = message.clone();
    protect_group_notice(&mut restricted, Some("member-a"), false);
    assert_eq!(restricted.server_id, "m42");
    assert_eq!(restricted.sender_id, "system");
    let Some(Content::System(notice)) = restricted.content.unwrap().content else {
        panic!("system content")
    };
    assert!(notice.attributes.is_empty());
    assert!(notice.body.is_empty());

    let mut full = message;
    protect_group_notice(&mut full, Some("member-a"), true);
    let Some(Content::System(notice)) = full.content.unwrap().content else {
        panic!("system content")
    };
    assert_eq!(notice.attributes[GROUP_NOTICE_AUDIENCE], r#"["member-a"]"#);
    assert_eq!(notice.attributes["user_id"], "member-b");
}

/// A notification is a group notice by its audience, whatever its business type.
#[test]
fn a_notification_with_an_audience_in_a_group_is_a_group_notice() {
    use flare_proto::common::{
        ConversationType, MessageContent, NotificationContent, message_content::Content,
    };
    let notification =
        |conversation_type: ConversationType, attributes: &[(&str, &str)]| flare_proto::Message {
            conversation_type: conversation_type as i32,
            channel_id: "c1".into(),
            content: Some(MessageContent {
                content: Some(Content::Notification(NotificationContent {
                    notification_type: "any.business.event".into(),
                    attributes: attributes
                        .iter()
                        .map(|(k, v)| (k.to_string(), v.to_string()))
                        .collect(),
                    ..Default::default()
                })),
            }),
            ..Default::default()
        };
    let audience = (GROUP_NOTICE_AUDIENCE, r#"["member-a"]"#);
    assert_eq!(
        group_notice_channel(&notification(ConversationType::Group, &[audience])),
        Some("c1")
    );
    assert_eq!(
        group_notice_channel(&notification(
            ConversationType::Single,
            &[audience, ("group_id", "g1")]
        )),
        Some("g1")
    );
    assert_eq!(
        group_notice_channel(&notification(ConversationType::Single, &[audience])),
        None
    );
    assert_eq!(
        group_notice_channel(&notification(
            ConversationType::Group,
            &[("group_id", "g1")]
        )),
        None
    );
}

#[test]
fn message_event_pagination_is_bounded_and_cursor_is_offset() {
    let pagination = flare_proto::common::Pagination {
        cursor: "40".to_string(),
        limit: 5_000,
        has_more: false,
        previous_cursor: String::new(),
        total_size: 0,
    };

    assert_eq!(message_event_limit(Some(&pagination)), 500);
    assert_eq!(message_event_offset(Some(&pagination)), 40);
}

#[test]
fn message_event_type_filter_rejects_unknown_values() {
    let status = message_event_type_filter(&[999]).expect_err("unknown event type");

    assert_eq!(status.code(), tonic::Code::InvalidArgument);
}

#[test]
fn message_export_task_draft_rejects_unbounded_request() {
    let ctx = Arc::new(Context::with_request_id("req-export").with_app_id("app-a"));

    let status = message_export_task_draft(&ctx, ExportMessagesRequest::default(), "export-key")
        .expect_err("bounded export request is required");

    assert_eq!(status.code(), tonic::Code::InvalidArgument);
}

#[test]
fn message_export_task_draft_uses_stable_request_identity() {
    let ctx = Arc::new(Context::with_request_id("req-export").with_app_id("app-a"));
    let request = ExportMessagesRequest {
        conversation_id: "conv-a".to_string(),
        time_range: Some(flare_proto::common::TimeRange {
            start_time: Some(1_700_000_000),
            end_time: Some(1_700_060_000),
        }),
        filters: Vec::new(),
    };

    let first =
        message_export_task_draft(&ctx, request.clone(), "export-key").expect("first draft");
    let second = message_export_task_draft(&ctx, request, "export-key").expect("second draft");

    assert_eq!(first.task_id, second.task_id);
    assert!(first.task_id.starts_with("export_"));
    assert_eq!(first.app_id, "app-a");
    assert_eq!(first.conversation_id, "conv-a");
}

#[test]
fn message_write_ledger_query_rejects_unbounded_scan() {
    let ctx = Arc::new(Context::with_request_id("req-ledger").with_app_id("app-a"));

    let status = message_write_ledger_query(&ctx, QueryMessageWriteLedgerRequest::default())
        .expect_err("bounded query is required");

    assert_eq!(status.code(), tonic::Code::InvalidArgument);
}

#[test]
fn message_write_ledger_query_uses_context_app_and_caps_page() {
    let ctx = Arc::new(Context::with_request_id("req-ledger").with_app_id("app-a"));
    let request = QueryMessageWriteLedgerRequest {
        conversation_id: " conv-a ".to_string(),
        updated_after: 1_700_000_000,
        pagination: Some(flare_proto::common::Pagination {
            cursor: "40".to_string(),
            limit: 5_000,
            has_more: false,
            previous_cursor: String::new(),
            total_size: 0,
        }),
        ..Default::default()
    };

    let query = message_write_ledger_query(&ctx, request).expect("ledger query");

    assert_eq!(query.app_id, "app-a");
    assert_eq!(query.conversation_id.as_deref(), Some("conv-a"));
    assert_eq!(query.limit, 500);
    assert_eq!(query.offset, 40);
    assert!(query.updated_after.is_some());
}

#[test]
fn message_write_ledger_query_rejects_app_override() {
    let ctx = Arc::new(Context::with_request_id("req-ledger").with_app_id("app-a"));
    let request = QueryMessageWriteLedgerRequest {
        app_id: "app-b".to_string(),
        server_id: "msg-a".to_string(),
        ..Default::default()
    };

    let status = message_write_ledger_query(&ctx, request).expect_err("app mismatch");

    assert_eq!(status.code(), tonic::Code::PermissionDenied);
}

// ---- 管理检索的验签与数据库不可用 ----

use crate::infrastructure::postgres_read::PgMessageStorage;
use crate::infrastructure::postgres_read::base::PostgresBaseStorage;
use ed25519_dalek::SigningKey;
use ed25519_dalek::pkcs8::{EncodePrivateKey, EncodePublicKey};
use flare_im_core_service_kit::control_auth::{
    CORE_PROJECTION_AUDIENCE, fixtures::ISSUER as TEST_ISSUER,
};
use flare_im_core_service_kit::staff_context::management_rpc_verifier;
use flare_im_server_runtime::auth::{KeySet, kid};
use flare_im_server_runtime::{SignedContextIdentity, SignedContextSigner};

const GATEWAY_KEY: [u8; 32] = [47; 32];
const HOOK_KEY: [u8; 32] = [48; 32];

fn pem(seed: [u8; 32]) -> (String, String) {
    let key = SigningKey::from_bytes(&seed);
    (
        key.to_pkcs8_pem(Default::default()).unwrap().to_string(),
        key.verifying_key()
            .to_public_key_pem(Default::default())
            .unwrap(),
    )
}

/// 网关钥与 hook 钥的公钥集，Staff 钉死 gateway。
fn staff_verifier() -> SignedContextVerifier {
    let mut keys = KeySet::empty();
    keys.insert(kid::GATEWAY, &pem(GATEWAY_KEY).1).unwrap();
    keys.insert(kid::HOOK, &pem(HOOK_KEY).1).unwrap();
    SignedContextVerifier::from_key_set(keys).require_staff_kid([kid::GATEWAY])
}

fn staff_token(seed: [u8; 32], key_id: &str, app: &str, permission: &str) -> String {
    SignedContextSigner::from_private_key(&pem(seed).0)
        .unwrap()
        .with_kid(key_id)
        .unwrap()
        .sign(
            &SignedContextIdentity::new(SignedActorType::Staff, "employee-1", app, "req-staff")
                .with_staff_grant(Some("tenant-1".into()), Some(permission.into()), 2)
                .with_trace_id("trace-staff"),
        )
        .unwrap()
}

/// 连一个不监听的回环端口：取连接立即失败，模拟数据库不可达（不需要真库）。
fn unreachable_store_handler(
    verifier: Option<SignedContextVerifier>,
) -> StorageReaderGrpcHandler<PgMessageStorage> {
    let pool = sqlx::postgres::PgPoolOptions::new()
        .acquire_timeout(std::time::Duration::from_millis(500))
        .connect_lazy("postgres://reader@127.0.0.1:1/flare")
        .unwrap();
    let storage = Arc::new(PgMessageStorage::new(
        PostgresBaseStorage { pool, cache: None },
        None,
        None,
    ));
    StorageReaderGrpcHandler {
        query_handler: Arc::new(MessageStorageQueryHandler::new(storage)),
        staff_verifier: verifier,
        read_verifier: None,
        trusted_integrations: Default::default(),
        roster_policy_endpoint: None,
        channels: Default::default(),
    }
}

fn with_metadata<T>(payload: T, entries: &[(&'static str, &str)]) -> Request<T> {
    let mut request = Request::new(payload);
    for (key, value) in entries {
        request.metadata_mut().append(*key, value.parse().unwrap());
    }
    request
}

async fn codes_of(
    handler: &StorageReaderGrpcHandler<PgMessageStorage>,
    entries: &[(&'static str, &str)],
) -> [tonic::Code; 5] {
    [
        handler
            .search_messages(with_metadata(SearchMessagesRequest::default(), entries))
            .await
            .unwrap_err()
            .code(),
        handler
            .get_message(with_metadata(
                GetMessageRequest {
                    message_id: "m1".into(),
                },
                entries,
            ))
            .await
            .unwrap_err()
            .code(),
        handler
            .query_message_events(with_metadata(
                QueryMessageEventsRequest {
                    message_id: "m1".into(),
                    ..Default::default()
                },
                entries,
            ))
            .await
            .unwrap_err()
            .code(),
        handler
            .query_message_write_ledger(with_metadata(
                QueryMessageWriteLedgerRequest {
                    conversation_id: "c1".into(),
                    ..Default::default()
                },
                entries,
            ))
            .await
            .unwrap_err()
            .code(),
        handler
            .export_messages(
                with_metadata(
                    ExportMessagesRequest {
                        conversation_id: "c1".into(),
                        ..Default::default()
                    },
                    entries,
                ),
                "export-key",
            )
            .await
            .unwrap_err()
            .code(),
    ]
}

/// 管理检索只认 admin-gateway 转发的 Staff 上下文：没有上下文、平台断言（旧 admin 受众或
/// control 受众）、hook 钥签的 Staff 上下文都是 UNAUTHENTICATED，没配 Cell 公钥集时同样拒绝；
/// 只带 `x-app-id` / `x-user-id` 元数据的调用不再能读任何应用。
#[tokio::test]
async fn admin_retrieval_requires_the_forwarded_staff_context() {
    let handler = unreachable_store_handler(Some(staff_verifier()));
    let unsigned = [("x-app-id", "app-a"), ("x-user-id", "employee-1")];
    let platform = flare_im_server_runtime::TokenService::from_ed25519_private_key(
        &pem([49; 32]).0,
        TEST_ISSUER,
        60,
    )
    .unwrap();
    let admin = format!(
        "Bearer {}",
        platform
            .generate_with_ed25519("employee-1", Some("app-a"), "admin", "flare-core-admin")
            .unwrap()
    );
    let control = format!(
        "Bearer {}",
        platform
            .generate_with_ed25519(
                "employee-1",
                Some("app-a"),
                "control",
                CORE_PROJECTION_AUDIENCE
            )
            .unwrap()
    );
    let forged = staff_token(HOOK_KEY, kid::HOOK, "app-a", MESSAGES_READ);
    let mut refused: Vec<Vec<(&'static str, &str)>> = vec![unsigned.to_vec()];
    for bearer in [admin.as_str(), control.as_str()] {
        let mut entries = unsigned.to_vec();
        entries.push(("authorization", bearer));
        refused.push(entries);
    }
    refused.push(vec![("x-flare-ctx", forged.as_str())]);
    for entries in &refused {
        assert_eq!(
            codes_of(&handler, entries).await,
            [tonic::Code::Unauthenticated; 5],
            "{entries:?}"
        );
    }

    // 没配 Cell 公钥集：有效上下文也拒绝。
    let valid = staff_token(GATEWAY_KEY, kid::GATEWAY, "app-a", MESSAGES_READ);
    let status = unreachable_store_handler(None)
        .get_message(with_metadata(
            GetMessageRequest {
                message_id: "m1".into(),
            },
            &[("x-flare-ctx", valid.as_str())],
        ))
        .await
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::Unauthenticated);
}

fn cell_read_handler() -> StorageReaderGrpcHandler<PgMessageStorage> {
    let keys = KeySet::from_sources(None, Some(&pem(HOOK_KEY).1))
        .unwrap()
        .unwrap();
    unreachable_store_handler(Some(management_rpc_verifier(keys.clone()))).with_head_readers(
        Some(SignedContextVerifier::from_key_set(keys)),
        Default::default(),
    )
}

/// Orchestrator 授权撤回、编辑等操作前以自身服务身份按 ID 读目标消息。只有
/// `MESSAGE_OPERATION_READERS` 里的 Service 能这样调 `GetMessage`（通过后走到存储，这里库
/// 不可达回 UNAVAILABLE）；别的 Service、用户与无签名调用仍然只能走 Staff 路径，被拒。
#[tokio::test]
async fn only_the_orchestrator_reads_a_message_for_an_operation_check() {
    let handler = cell_read_handler();
    let service = |actor_type, actor: &str| {
        SignedContextSigner::from_private_key(&pem(HOOK_KEY).0)
            .unwrap()
            .sign(&SignedContextIdentity::new(
                actor_type, actor, "app-a", "req-op",
            ))
            .unwrap()
    };
    let get = |token: String| {
        let handler = &handler;
        async move {
            handler
                .get_message(with_metadata(
                    GetMessageRequest {
                        message_id: "m1".into(),
                    },
                    &[("x-flare-ctx", token.as_str())],
                ))
                .await
                .unwrap_err()
                .code()
        }
    };
    assert_eq!(
        get(service(SignedActorType::Service, "flare-orchestrator")).await,
        tonic::Code::Unavailable
    );
    for token in [
        service(SignedActorType::Service, "flare-media"),
        service(SignedActorType::User, "flare-orchestrator"),
        service(SignedActorType::System, "flare-orchestrator"),
    ] {
        let code = get(token).await;
        assert!(
            matches!(
                code,
                tonic::Code::Unauthenticated | tonic::Code::PermissionDenied
            ),
            "{code:?}"
        );
    }
}

/// 批量定位只给 Orchestrator 做消息操作核对：它自己签的 Service 上下文通过（再过请求校验，
/// 合法的一批走到存储，库不可达回 UNAVAILABLE）；别的 Service、用户、系统身份与无签名调用都
/// 被拒，到不了存储。
#[tokio::test]
async fn only_the_orchestrator_locates_messages_and_only_a_bounded_batch() {
    let handler = cell_read_handler();
    let token = |actor_type, actor: &str| {
        SignedContextSigner::from_private_key(&pem(HOOK_KEY).0)
            .unwrap()
            .sign(&SignedContextIdentity::new(
                actor_type,
                actor,
                "app-a",
                "req-locate",
            ))
            .unwrap()
    };
    let locate = |ids: Vec<String>, metadata: Vec<(&'static str, String)>| {
        let handler = &handler;
        async move {
            let entries: Vec<(&'static str, &str)> =
                metadata.iter().map(|(k, v)| (*k, v.as_str())).collect();
            handler
                .locate_messages(with_metadata(
                    LocateMessagesRequest {
                        server_msg_ids: ids,
                    },
                    &entries,
                ))
                .await
                .unwrap_err()
                .code()
        }
    };
    let ids = |n: usize| (0..n).map(|i| format!("m{i}")).collect::<Vec<_>>();
    let orchestrator = token(SignedActorType::Service, "flare-orchestrator");
    assert_eq!(
        locate(
            ids(MAX_LOCATED_MESSAGES),
            vec![("x-flare-ctx", orchestrator.clone())]
        )
        .await,
        tonic::Code::Unavailable
    );
    for bad in [
        Vec::new(),
        ids(MAX_LOCATED_MESSAGES + 1),
        vec!["m1".to_string(), "m1".to_string()],
        vec![" ".to_string()],
        vec!["m".repeat(MAX_LOCATED_MESSAGE_ID_BYTES + 1)],
    ] {
        assert_eq!(
            locate(bad, vec![("x-flare-ctx", orchestrator.clone())]).await,
            tonic::Code::InvalidArgument
        );
    }
    for metadata in [
        vec![(
            "x-flare-ctx",
            token(SignedActorType::Service, "flare-media"),
        )],
        vec![(
            "x-flare-ctx",
            token(SignedActorType::User, "flare-orchestrator"),
        )],
        vec![(
            "x-flare-ctx",
            token(SignedActorType::System, "flare-orchestrator"),
        )],
        vec![
            ("x-app-id", "app-a".to_string()),
            ("x-actor-type", "2".to_string()),
        ],
        Vec::new(),
    ] {
        let code = locate(ids(1), metadata).await;
        assert!(
            matches!(
                code,
                tonic::Code::Unauthenticated | tonic::Code::PermissionDenied
            ),
            "{code:?}"
        );
    }
}

/// 权限码按 RPC 族复核：四条检索要 `core:messages:read`，导出要 `core:messages:export`；
/// 别的码一律 PERMISSION_DENIED。通过鉴权的检索走到存储，连不上的库回 UNAVAILABLE；通过鉴权
/// 的导出先过请求校验（这里的草稿缺时间范围，INVALID_ARGUMENT）。
#[tokio::test]
async fn admin_retrieval_checks_the_permission_code_per_rpc_family() {
    let handler = unreachable_store_handler(Some(staff_verifier()));
    let read = staff_token(GATEWAY_KEY, kid::GATEWAY, "app-a", MESSAGES_READ);
    let export = staff_token(GATEWAY_KEY, kid::GATEWAY, "app-a", MESSAGES_EXPORT);
    let other = staff_token(
        GATEWAY_KEY,
        kid::GATEWAY,
        "app-a",
        "core:conversations:read",
    );
    let denied = tonic::Code::PermissionDenied;
    let reached = tonic::Code::Unavailable;
    assert_eq!(
        codes_of(&handler, &[("x-flare-ctx", read.as_str())]).await,
        [reached, reached, reached, reached, denied]
    );
    assert_eq!(
        codes_of(&handler, &[("x-flare-ctx", export.as_str())]).await,
        [denied, denied, denied, denied, tonic::Code::InvalidArgument]
    );
    assert_eq!(
        codes_of(&handler, &[("x-flare-ctx", other.as_str())]).await,
        [denied; 5]
    );
}

/// 应用只取自签名：台账查询指名别的应用回 PERMISSION_DENIED，`x-app-id` 元数据改不了
/// 签名应用；请求号与追踪号先取签名里的。
#[tokio::test]
async fn the_admin_app_comes_from_the_signed_context_only() {
    let handler = unreachable_store_handler(Some(staff_verifier()));
    let read = staff_token(GATEWAY_KEY, kid::GATEWAY, "app-a", MESSAGES_READ);
    let status = handler
        .query_message_write_ledger(with_metadata(
            QueryMessageWriteLedgerRequest {
                app_id: "app-b".into(),
                conversation_id: "c1".into(),
                ..Default::default()
            },
            &[("x-flare-ctx", read.as_str()), ("x-app-id", "app-b")],
        ))
        .await
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::PermissionDenied);

    let staff = flare_im_core_service_kit::staff_context::require_staff(
        &with_metadata((), &[("x-flare-ctx", read.as_str())]),
        &staff_verifier(),
        MESSAGES_READ,
    )
    .unwrap();
    let metadata = with_metadata(
        (),
        &[
            ("x-app-id", "app-b"),
            ("x-user-id", "intruder"),
            ("x-request-id", "req-7"),
            ("x-trace-id", "trace-7"),
        ],
    );
    let ctx = admin_context(metadata.metadata(), &staff);
    assert_eq!(ctx.app_id(), Some("app-a"));
    assert_eq!(ctx.user_id(), Some("employee-1"));
    // 签名里的请求号与追踪号优先于元数据。
    assert_eq!(ctx.request_id(), "req-staff");
    assert_eq!(ctx.trace_id(), "trace-staff");
}

/// 非 UNAVAILABLE 的存储失败也按错误码分类，状态里只有固定说明：数据库报文、SQL 片段、
/// 请求里的取值与系统错误文本都不出现。修复前这些都是带 `err.to_string()` 原文的
/// INTERNAL（系统错误的原文里就是数据库报文）。
#[test]
fn storage_failures_are_classified_and_never_carry_their_text() {
    use flare_im_server_runtime::error::{ErrorCode, FlareError, map_infra_error};
    use flare_im_server_runtime::flare_err;
    const RAW: &str = "relation \"messages\" leak-marker-77 at 10.0.0.7:5432";
    let cases: Vec<(FlareError, tonic::Code)> = vec![
        (
            FlareError::system(format!("Failed to query: {RAW}")),
            tonic::Code::Internal,
        ),
        (
            map_infra_error(RAW, ErrorCode::DatabaseError, format!("query {RAW}")),
            tonic::Code::Internal,
        ),
        (
            flare_err!(ErrorCode::DeserializationError, RAW),
            tonic::Code::Internal,
        ),
        (
            flare_err!(ErrorCode::InvalidParameter, format!("app {RAW}")),
            tonic::Code::InvalidArgument,
        ),
        (
            flare_err!(ErrorCode::BadRequest, RAW),
            tonic::Code::InvalidArgument,
        ),
        (
            flare_err!(ErrorCode::OperationTimeout, RAW),
            tonic::Code::DeadlineExceeded,
        ),
        (
            flare_err!(ErrorCode::MessageNotFound, RAW),
            tonic::Code::NotFound,
        ),
        (
            flare_err!(ErrorCode::PermissionDenied, RAW),
            tonic::Code::PermissionDenied,
        ),
        (
            flare_err!(ErrorCode::OperationNotSupported, RAW),
            tonic::Code::Unimplemented,
        ),
        (
            flare_err!(ErrorCode::ServiceUnavailable, RAW),
            tonic::Code::Unavailable,
        ),
        (
            flare_err!(ErrorCode::NetworkConnectionLost, RAW),
            tonic::Code::Unavailable,
        ),
    ];
    for (err, code) in cases {
        let status = storage_failure(&err, StorageRead::Lookup);
        assert_eq!(status.code(), code, "{err}");
        for leaked in ["leak-marker-77", "10.0.0.7", "relation", "系统错误"] {
            assert!(
                !status.message().contains(leaked),
                "{err} leaked {leaked}: {status:?}"
            );
        }
    }
}

/// 列表类读（列表、检索、窗口、导出、账本、会话事件与会话头）没有「不存在」：存储层报不存在
/// 回 INTERNAL，而不是让调用方以为要找的东西不存在；其余分类与按 id 取一条相同。修复前所有读
/// 都把 MessageNotFound 回 NOT_FOUND。
#[test]
fn not_found_is_only_an_answer_for_lookups() {
    use flare_im_server_runtime::error::ErrorCode;
    use flare_im_server_runtime::flare_err;
    let missing = flare_err!(ErrorCode::MessageNotFound, "message m1 at 10.0.0.7");
    assert_eq!(
        storage_failure(&missing, StorageRead::Lookup).code(),
        tonic::Code::NotFound
    );
    let status = storage_failure(&missing, StorageRead::Listing);
    assert_eq!(status.code(), tonic::Code::Internal, "{status:?}");
    assert!(!status.message().contains("10.0.0.7"), "{status:?}");
    for (code, expected) in [
        (ErrorCode::ServiceUnavailable, tonic::Code::Unavailable),
        (ErrorCode::OperationTimeout, tonic::Code::DeadlineExceeded),
        (ErrorCode::InvalidParameter, tonic::Code::InvalidArgument),
        (ErrorCode::PermissionDenied, tonic::Code::PermissionDenied),
        (ErrorCode::OperationNotSupported, tonic::Code::Unimplemented),
        (ErrorCode::DeserializationError, tonic::Code::Internal),
    ] {
        let err = flare_err!(code, "x");
        assert_eq!(
            storage_failure(&err, StorageRead::Listing).code(),
            expected,
            "{code:?}"
        );
    }
}

/// 读标签失败时回分好类的错误，而不是空列表（调用方分不清「没有标签」与「存储故障」）。
#[tokio::test]
async fn listing_tags_reports_storage_failures_instead_of_an_empty_list() {
    let handler = unreachable_store_handler(Some(staff_verifier()));
    let status = handler
        .list_message_tags(signed_request(
            ListMessageTagsRequest::default(),
            SignedActorType::User,
            "u1",
        ))
        .await
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::Unavailable, "{status:?}");
    assert!(!status.message().contains("127.0.0.1"), "{status:?}");
}

/// 数据库不可达是可重试的 UNAVAILABLE（管理检索与其他读一样），且不带数据库错误文本；
/// 修复前一律 INTERNAL，Admin Gateway 只能回 500。
#[tokio::test]
async fn an_unreachable_database_is_unavailable_not_internal() {
    let handler = unreachable_store_handler(Some(staff_verifier()));
    let staff = staff_token(GATEWAY_KEY, kid::GATEWAY, "app-a", MESSAGES_READ);
    let status = handler
        .get_message(with_metadata(
            GetMessageRequest {
                message_id: "m1".into(),
            },
            &[("x-flare-ctx", staff.as_str())],
        ))
        .await
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::Unavailable, "{status:?}");
    assert!(!status.message().contains("127.0.0.1"), "{status:?}");

    let status = handler
        .search_messages(with_metadata(
            SearchMessagesRequest::default(),
            &[("x-flare-ctx", staff.as_str())],
        ))
        .await
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::Unavailable, "{status:?}");

    let status = handler
        .query_message_write_ledger(with_metadata(
            QueryMessageWriteLedgerRequest {
                conversation_id: "c1".into(),
                updated_after: 1_700_000_000,
                ..Default::default()
            },
            &[("x-flare-ctx", staff.as_str())],
        ))
        .await
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::Unavailable, "{status:?}");

    let status = handler
        .query_messages_by_seq(signed_request(
            QueryMessagesBySeqRequest {
                conversation_id: "c1".into(),
                ..Default::default()
            },
            SignedActorType::User,
            "u1",
        ))
        .await
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::Unavailable, "{status:?}");
}

// ---- 按 seq 读与批量窗口：请求体 user_id 与签名用户绑定（W13-R2）----

/// 带 [`signed_ctx`] 的请求：与读接口边界放行后处理器收到的相同。
fn signed_request<T>(payload: T, actor_type: SignedActorType, actor: &str) -> Request<T> {
    let mut request = Request::new(payload);
    request
        .extensions_mut()
        .insert(signed_ctx(actor_type, actor));
    request
}

/// 经真实验签得到的上下文（带 `VerifiedContext`），与读接口边界放行后处理器拿到的相同。
fn signed_ctx(actor_type: SignedActorType, actor: &str) -> flare_im_server_runtime::context::Ctx {
    let key = SigningKey::from_bytes(&[61; 32]);
    let signer = flare_im_server_runtime::SignedContextSigner::from_private_key(
        &key.to_pkcs8_pem(Default::default()).unwrap(),
    )
    .unwrap();
    let verifier = flare_im_server_runtime::SignedContextVerifier::from_public_key(
        &key.verifying_key()
            .to_public_key_pem(Default::default())
            .unwrap(),
    )
    .unwrap();
    let token = signer
        .sign(&flare_im_server_runtime::SignedContextIdentity::new(
            actor_type, actor, "app-a", "req-bind",
        ))
        .unwrap();
    let mut metadata = tonic::metadata::MetadataMap::new();
    metadata.insert("x-flare-ctx", token.parse().unwrap());
    flare_im_server_runtime::grpc::middleware::signed_context::verify_signed_context_metadata(
        &metadata, &verifier,
    )
    .unwrap()
}

/// 签名的 User 只能按自己的可见性下限读：请求体填别人回 PERMISSION_DENIED，留空补成签名
/// 用户；Service、AppAdmin 签名与未签名的调用仍按请求体（留空即不加下限）。修复前请求体
/// 原样生效，同应用的用户可以指名他人。
#[test]
fn signed_users_read_only_with_their_own_visibility_floor() {
    let alice = signed_ctx(SignedActorType::User, "alice");
    assert_eq!(
        bound_read_user(&alice, "alice".into()).unwrap().as_deref(),
        Some("alice")
    );
    assert_eq!(
        bound_read_user(&alice, String::new()).unwrap().as_deref(),
        Some("alice")
    );
    for other in ["bob", "alice ", "ALICE"] {
        let status = bound_read_user(&alice, other.into()).unwrap_err();
        assert_eq!(status.code(), tonic::Code::PermissionDenied, "{other:?}");
        assert!(!status.message().contains(other.trim()), "{status:?}");
    }

    for (actor_type, actor) in [
        (SignedActorType::Service, "flare-sync-orchestrator"),
        (SignedActorType::AppAdmin, "admin-1"),
    ] {
        let ctx = signed_ctx(actor_type, actor);
        assert_eq!(
            bound_read_user(&ctx, "bob".into()).unwrap().as_deref(),
            Some("bob"),
            "{actor_type:?}"
        );
        assert_eq!(bound_read_user(&ctx, String::new()).unwrap(), None);
    }

    let unsigned: flare_im_server_runtime::context::Ctx = Arc::new(
        Context::with_request_id("req-legacy")
            .with_app_id("app-a")
            .with_user_id("alice"),
    );
    assert_eq!(
        bound_read_user(&unsigned, "bob".into()).unwrap().as_deref(),
        Some("bob")
    );
    assert_eq!(bound_read_user(&unsigned, String::new()).unwrap(), None);
}

/// 没有经过读接口边界（请求里没有上下文）的读不回落到根上下文，一律 UNAUTHENTICATED。
#[tokio::test]
async fn reads_without_a_context_are_refused() {
    let handler = unreachable_store_handler(None);
    let status = handler
        .query_messages_by_seq(Request::new(QueryMessagesBySeqRequest {
            conversation_id: "group:g1".into(),
            after_seq: 0,
            limit: 10,
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::Unauthenticated);
    let status = handler
        .query_conversation_events(Request::new(QueryConversationEventsRequest {
            conversation_id: "group:g1".into(),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::Unauthenticated);
}
