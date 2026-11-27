//! 已读相关读写的真库校验：
//! - 群聊已读摘要与已读名单：读接口 `MessageReadReceiptService` 经仓储读成员的已读水位（由
//!   `mark_as_read` 推进，即已读回执消费者写的那一列）与消息表；
//! - Orchestrator 核对上行事件操作者的成员查找（`ext["member_ids"]`）：隐藏了会话的仍是成员；
//! - 撤回、删除与未读：状态按 proto `MessageStatus` 判断，撤回后未读不再含这条消息；
//! - 服务身份按用户读「有新未读消息的会话」（`ConversationInternalReadService`）：与会话列表
//!   摘要同一个未读。
//!
//! 需要 `FLARE_CORE_CONVERSATION_TEST_DATABASE_URL`（任意可建 schema 的 PostgreSQL）。用例标了
//! `#[ignore]`：默认的 `cargo test` 只记为 ignored，`-- --ignored` 显式运行时变量必须已设置。
//! 表结构取自 `initial/schema.sql`，建在独立 schema 里，跑完整个删掉。

use std::sync::Arc;
use std::time::Instant;

use flare_grpc_proto::conversation::message_read_receipt_service_server::MessageReadReceiptService;
use flare_grpc_proto::conversation::{
    GetMessageReadSummariesRequest, GetMessageReadSummariesResponse, ListMessageReadersRequest,
    ListMessageReadersResponse, MessageReadSummary, MessageReaderState,
};
use flare_im_server_runtime::context::{ActorContext, ActorType, Context};
use flare_im_server_runtime::error::Result as FlareResult;
use flare_im_transport::common::conversation::{
    generate_group_conversation_id, generate_single_chat_conversation_id,
};
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;

use crate::application::handlers::{ConversationCommandHandler, ConversationQueryHandler};
use crate::bootstrap::config::ConversationConfig;
use crate::domain::model::{ConversationDomainConfig, DevicePresence};
use crate::domain::repository::{ConversationRepository, PresenceRepository, PresenceUpdate};
use crate::domain::service::ConversationDomainService;
use crate::infrastructure::persistence::PostgresConversationRepository;
use crate::infrastructure::persistence::redis_presence::RedisPresenceRepository;
use crate::interface::grpc::ConversationGrpcHandler;

mod unread_tests;
use unread_tests::*;
mod member_settings_tests;
mod member_views_tests;
mod receipts_tests;
mod recent_unread_tests;

/// The production adapters, assembled here as bootstrap does.
type Adapters = (
    crate::infrastructure::persistence::PostgresConversationRepository,
    crate::infrastructure::persistence::redis_presence::RedisPresenceRepository,
    crate::infrastructure::rpc::StorageReaderClient,
);
type Domain = crate::domain::service::ConversationDomainService<
    crate::infrastructure::persistence::PostgresConversationRepository,
    crate::infrastructure::persistence::redis_presence::RedisPresenceRepository,
    crate::infrastructure::rpc::StorageReaderClient,
>;

const ENV_DATABASE_URL: &str = "FLARE_CORE_CONVERSATION_TEST_DATABASE_URL";
const TENANT: &str = "tenant-a";

fn test_config() -> Arc<ConversationConfig> {
    Arc::new(ConversationConfig {
        mq_backend: "nats".into(),
        redis_url: "redis://127.0.0.1:9/".into(),
        postgres_url: None,
        postgres_max_connections: 1,
        postgres_min_connections: 0,
        postgres_acquire_timeout_seconds: 1,
        postgres_idle_timeout_seconds: 60,
        postgres_max_lifetime_seconds: 600,
        conversation_state_prefix: "test:state".into(),
        conversation_unread_prefix: "test:unread".into(),
        user_cursor_prefix: "test:cursor".into(),
        presence_prefix: "test:presence".into(),
        large_conversation_precise_unread_threshold: 500,
        storage_reader_service: None,
        recent_message_limit: 20,
        default_policy: crate::domain::model::ConversationPolicy {
            conflict_resolution: crate::domain::model::ConflictResolutionPolicy::Coexist,
            max_devices: 5,
            allow_anonymous: false,
            allow_history_sync: true,
            metadata: Default::default(),
        },
        jetstream_url: None,
        jetstream_operation_subject: None,
        jetstream_events_subject: None,
        jetstream_group: None,
        jetstream_stream_specs: vec![],
        kafka_brokers: vec![],
        kafka_client_id: "test".into(),
        jetstream_ensure_subject: None,
        jetstream_ensure_group: None,
    })
}

fn initial_schema() -> String {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../initial/schema.sql");
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()))
}

/// 从初始模型里原样取出一张表的建表语句（到第一个独占一行的 `);`）。
fn create_table(baseline: &str, table: &str) -> String {
    let start = baseline
        .find(&format!("CREATE TABLE {table} ("))
        .unwrap_or_else(|| panic!("{table} not in baseline"));
    let end = baseline[start..]
        .find("\n);")
        .unwrap_or_else(|| panic!("{table} block not closed"));
    format!("{};", &baseline[start..start + end + 2])
}

/// 初始模型里给 `table` 建索引的语句（读路径依赖的索引与线上一致）。
fn indexes(baseline: &str, table: &str) -> String {
    baseline
        .lines()
        .filter(|line| line.starts_with("CREATE") && line.contains(&format!(" ON {table}(")))
        .collect::<Vec<_>>()
        .join("\n")
}

async fn isolated_schema(url: &str) -> (PgPool, PgPool, String) {
    let admin = PgPool::connect(url).await.expect("connect test database");
    let schema = format!("conv_receipts_{}", uuid::Uuid::new_v4().simple());
    sqlx::query(&format!("CREATE SCHEMA {schema}"))
        .execute(&admin)
        .await
        .unwrap();
    let search_path = schema.clone();
    let pool = PgPoolOptions::new()
        .max_connections(2)
        .after_connect(move |conn, _| {
            let schema = search_path.clone();
            Box::pin(async move {
                sqlx::query(&format!("SET search_path TO {schema}"))
                    .execute(conn)
                    .await?;
                Ok(())
            })
        })
        .connect(url)
        .await
        .unwrap();
    let baseline = initial_schema();
    let ddl = [
        create_table(&baseline, "messages"),
        create_table(&baseline, "message_visibility"),
        indexes(&baseline, "messages"),
        create_table(&baseline, "conversations"),
        create_table(&baseline, "conversation_participants"),
        indexes(&baseline, "conversation_participants"),
        create_table(&baseline, "user_sync_cursor"),
        create_table(&baseline, "user_notification_settings"),
    ]
    .join("\n");
    sqlx::raw_sql(&ddl).execute(&pool).await.unwrap();
    (admin, pool, schema)
}

async fn drop_schema(admin: PgPool, pool: PgPool, schema: &str) {
    pool.close().await;
    sqlx::query(&format!("DROP SCHEMA {schema} CASCADE"))
        .execute(&admin)
        .await
        .unwrap();
    admin.close().await;
}

async fn conversation(pool: &PgPool, id: &str, kind: i32) {
    sqlx::query(
        "INSERT INTO conversations (tenant_id, conversation_id, conversation_type, display_name, \
         lifecycle_state) VALUES ($1, $2, $3, $2, 'active')",
    )
    .bind(TENANT)
    .bind(id)
    .bind(kind)
    .execute(pool)
    .await
    .unwrap();
}

/// A member: `hidden` hid the conversation, `quit` left it.
async fn member(
    pool: &PgPool,
    cid: &str,
    user: &str,
    visible_from_seq: i64,
    hidden: bool,
    quit: bool,
) {
    sqlx::query(
        "INSERT INTO conversation_participants (tenant_id, conversation_id, user_id, \
         visible_from_seq, is_deleted, quit_at) VALUES ($1, $2, $3, $4, $5, \
         CASE WHEN $6 THEN CURRENT_TIMESTAMP END)",
    )
    .bind(TENANT)
    .bind(cid)
    .bind(user)
    .bind(visible_from_seq)
    .bind(hidden)
    .bind(quit)
    .execute(pool)
    .await
    .unwrap();
}

/// `count` members `{prefix}{i}` with no read position, in one statement.
async fn many_members(pool: &PgPool, cid: &str, prefix: &str, count: i64) {
    sqlx::query(
        "INSERT INTO conversation_participants (tenant_id, conversation_id, user_id) \
         SELECT $1, $2, $3 || lpad(i::text, 6, '0') FROM generate_series(1, $4) AS i",
    )
    .bind(TENANT)
    .bind(cid)
    .bind(prefix)
    .bind(count)
    .execute(pool)
    .await
    .unwrap();
}

async fn message(pool: &PgPool, cid: &str, id: &str, seq: i64, sender: &str, status: i32) {
    sqlx::query(
        "INSERT INTO messages (tenant_id, server_id, conversation_id, sender_id, seq, status) \
         VALUES ($1, $2, $3, $4, $5, $6)",
    )
    .bind(TENANT)
    .bind(id)
    .bind(cid)
    .bind(sender)
    .bind(seq)
    .bind(status)
    .execute(pool)
    .await
    .unwrap();
}

fn user(user: &str) -> Context {
    Context::with_request_id("req-receipts")
        .with_tenant_id(TENANT)
        .with_user_id(user)
}

struct EmptyPresence;

#[async_trait::async_trait]
impl PresenceRepository for EmptyPresence {
    async fn list_devices(&self, _: &Context, _: &str) -> FlareResult<Vec<DevicePresence>> {
        Ok(Vec::new())
    }

    async fn update_presence(&self, _: &Context, _: PresenceUpdate) -> FlareResult<()> {
        Ok(())
    }
}

fn handler(repo: Arc<PostgresConversationRepository>) -> ConversationGrpcHandler<Adapters> {
    let presence = Arc::new(RedisPresenceRepository::new(
        Arc::new(redis::Client::open("redis://127.0.0.1:9/").unwrap()),
        test_config(),
    ));
    let domain = Arc::new(Domain::new(
        repo.clone(),
        presence,
        None,
        ConversationDomainConfig::default(),
    ));
    ConversationGrpcHandler::new(
        Arc::new(ConversationCommandHandler::new(domain.clone())),
        Arc::new(ConversationQueryHandler::new(repo, None, domain)),
    )
}

fn ids(ids: &[&str]) -> Vec<String> {
    ids.iter().map(|id| id.to_string()).collect()
}

async fn summaries(
    handler: &ConversationGrpcHandler<Adapters>,
    caller: &str,
    cid: &str,
    server_msg_ids: Vec<String>,
) -> Result<GetMessageReadSummariesResponse, tonic::Status> {
    let mut request = tonic::Request::new(GetMessageReadSummariesRequest {
        conversation_id: cid.into(),
        server_msg_ids,
    });
    flare_im_server_runtime::client::set_context_metadata(&mut request, &user(caller));
    handler
        .get_message_read_summaries(request)
        .await
        .map(tonic::Response::into_inner)
}

async fn readers(
    handler: &ConversationGrpcHandler<Adapters>,
    caller: &str,
    cid: &str,
    server_msg_id: &str,
    state: MessageReaderState,
    cursor: &str,
    limit: i32,
) -> Result<ListMessageReadersResponse, tonic::Status> {
    let mut request = tonic::Request::new(ListMessageReadersRequest {
        conversation_id: cid.into(),
        server_msg_id: server_msg_id.into(),
        state: state as i32,
        cursor: cursor.into(),
        limit,
    });
    flare_im_server_runtime::client::set_context_metadata(&mut request, &user(caller));
    handler
        .list_message_readers(request)
        .await
        .map(tonic::Response::into_inner)
}

fn summary(id: &str, read: u32, unread: u32) -> MessageReadSummary {
    MessageReadSummary {
        server_msg_id: id.into(),
        read_count: read,
        unread_count: unread,
        total: read + unread,
    }
}

const SENT: i32 = flare_proto::common::MessageStatus::Sent as i32;
const RECALLED: i32 = flare_proto::common::MessageStatus::Recalled as i32;
const DELETED: i32 = flare_proto::common::MessageStatus::Deleted as i32;

/// The member lookup request (`member_ids`) the Orchestrator's membership check sends, as `ctx`.
async fn lookup(
    handler: &ConversationGrpcHandler<Adapters>,
    ctx: &Context,
    cid: &str,
    key: &str,
    user_ids: &str,
) -> Result<Vec<String>, tonic::Status> {
    use flare_grpc_proto::conversation::conversation_read_service_server::ConversationReadService;
    let mut request = tonic::Request::new(
        flare_grpc_proto::conversation::ListConversationParticipantsRequest {
            conversation_id: cid.into(),
            ext: [(key.to_string(), user_ids.to_string())].into(),
            ..Default::default()
        },
    );
    flare_im_server_runtime::client::set_context_metadata(&mut request, ctx);
    handler
        .list_conversation_participants(request)
        .await
        .map(|response| {
            response
                .into_inner()
                .participants
                .into_iter()
                .map(|participant| participant.user_id)
                .collect()
        })
}

fn orchestrator() -> Context {
    Context::with_request_id("req-membership")
        .with_tenant_id(TENANT)
        .with_actor(ActorContext::new("flare-orchestrator").with_type(ActorType::Service))
}
