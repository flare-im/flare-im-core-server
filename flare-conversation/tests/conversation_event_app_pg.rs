//! 会话事件消费者的应用隔离（W9-S3 F1）：消费者曾把应用写死为 `"0"`，非 0 应用的会话 seq、
//! 成员未读与已读游标从不推进；单聊会话 ID 不含应用，同一 user_id 对出现在两个应用时，非 0
//! 应用的事件还会改写应用 0 的同 ID 会话。
//!
//! 这里让两个应用各有同一 user_id 对、同一会话 ID，经 [`ConversationEventHandler`]（两个 MQ
//! 消费者共用的处理）喂事件，核对各自的会话行与成员行只被各自的事件更新；没有应用或应用
//! 不一致的事件被拒绝，任何应用都不写。另核对存量回填脚本
//! `scripts/backfill_conversation_last_message_seq.sql` 按应用回填、只升不降、可重复执行。
//!
//! 需要 `FLARE_CORE_CONVERSATION_TEST_DATABASE_URL`（任意可建 schema 的 PostgreSQL）。用例标了
//! `#[ignore]`：默认的 `cargo test` 只记为 ignored，`-- --ignored` 显式运行时变量必须已设置，
//! 否则直接失败。表结构取自 `initial/schema.sql`，建在独立 schema 里，跑完整个删掉。

use std::collections::HashMap;
use std::sync::Arc;

use flare_conversation::domain::{ConflictResolutionPolicy, ConversationPolicy};
use flare_conversation::infrastructure::adapters::presence_redis::RedisPresenceRepository;
use flare_conversation::infrastructure::postgres_write::PostgresConversationRepository;
use flare_conversation::infrastructure::postgres_write::PostgresConversationSettings;
use flare_conversation::interface::consumer::ConversationEventHandler;
use flare_im_core_protocol::common::{
    CustomEvent, Event, EventType, Message, MqEnvelope, MqPayloadKind, ReadReceiptEvent, event,
    mq_envelope,
};
use flare_im_server_runtime::error::ErrorCode;
use prost::Message as _;
use sqlx::postgres::PgPoolOptions;
use sqlx::{PgPool, Row};

type Domain = flare_conversation::application::handlers::ConversationCommandHandler<
    flare_conversation::infrastructure::postgres_write::PostgresConversationRepository,
    flare_conversation::infrastructure::adapters::presence_redis::RedisPresenceRepository,
>;

const ENV_DATABASE_URL: &str = "FLARE_CORE_CONVERSATION_TEST_DATABASE_URL";
const APP_ZERO: &str = "0";
const APP_B: &str = "app-w10a-b";
/// 两个应用里同一个会话 ID（单聊 ID 只由两名用户 id 推出，不含应用）。
const CID: &str = "1AW10A0000000000AB";
/// 会话确保用的单聊 ID（`validate_conversation_id` 要求 `1A` + 16 位 Crockford Base32）。
const ENSURE_B: &str = "1AW10A00000000000B";
const ENSURE_NONE: &str = "1AW10A00000000000C";
const ENSURE_CONFLICT: &str = "1AW10A00000000000D";
const ALICE: &str = "alice";
const BOB: &str = "bob";

const PRESENCE_PREFIX: &str = "test:presence";

fn test_settings() -> PostgresConversationSettings {
    PostgresConversationSettings {
        default_policy: ConversationPolicy {
            conflict_resolution: ConflictResolutionPolicy::Coexist,
            max_devices: 5,
            allow_anonymous: false,
            allow_history_sync: true,
            metadata: Default::default(),
        },
        large_conversation_precise_unread_threshold: 500,
    }
}

fn initial_schema() -> String {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../initial/schema.sql");
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {}: {e}", path.display()))
}

fn backfill_script() -> String {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../scripts/backfill_conversation_last_message_seq.sql");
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

async fn isolated_schema(url: &str) -> (PgPool, PgPool, String) {
    let admin = PgPool::connect(url).await.expect("connect test database");
    let schema = format!("conv_event_app_{}", uuid::Uuid::new_v4().simple());
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
        .execute(&admin)
        .await
        .unwrap();
    let search_path = schema.clone();
    let pool = PgPoolOptions::new()
        .max_connections(2)
        .after_connect(move |conn, _| {
            let schema = search_path.clone();
            Box::pin(async move {
                sqlx::query(sqlx::AssertSqlSafe(format!("SET search_path TO {schema}")))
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
        create_table(&baseline, "conversations"),
        create_table(&baseline, "command_idempotency"),
        create_table(&baseline, "conversation_participants"),
    ]
    .join("\n");
    sqlx::raw_sql(sqlx::AssertSqlSafe(ddl.as_str()))
        .execute(&pool)
        .await
        .unwrap();
    (admin, pool, schema)
}

async fn drop_schema(admin: PgPool, pool: PgPool, schema: &str) {
    pool.close().await;
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
        .execute(&admin)
        .await
        .unwrap();
    admin.close().await;
}

async fn seed_conversation(
    pool: &PgPool,
    app: &str,
    cid: &str,
    last_message_seq: Option<i64>,
    members: &[&str],
) {
    sqlx::query(
        "INSERT INTO conversations (app_id, conversation_id, conversation_type, last_message_seq) \
         VALUES ($1, $2, 1, $3)",
    )
    .bind(app)
    .bind(cid)
    .bind(last_message_seq)
    .execute(pool)
    .await
    .unwrap();
    for user in members {
        sqlx::query(
            "INSERT INTO conversation_participants (app_id, conversation_id, user_id) \
             VALUES ($1, $2, $3)",
        )
        .bind(app)
        .bind(cid)
        .bind(user)
        .execute(pool)
        .await
        .unwrap();
    }
}

async fn seed_messages(pool: &PgPool, app: &str, cid: &str, sender: &str, seqs: &[i64]) {
    for seq in seqs {
        sqlx::query(
            "INSERT INTO messages (app_id, server_id, conversation_id, sender_id, seq, status) \
             VALUES ($1, $2, $3, $4, $5, 2)",
        )
        .bind(app)
        .bind(format!("{cid}-{seq}"))
        .bind(cid)
        .bind(sender)
        .bind(seq)
        .execute(pool)
        .await
        .unwrap();
    }
}

/// 一个会话行与其成员行的可比快照。
#[derive(Debug, Clone, PartialEq, Eq)]
struct ConversationState {
    last_message_seq: Option<i64>,
    /// (user_id, last_read_seq, unread_count)，按 user_id 排序。
    members: Vec<(String, i64, i32)>,
}

async fn state(pool: &PgPool, app: &str, cid: &str) -> Option<ConversationState> {
    let row = sqlx::query(
        "SELECT last_message_seq FROM conversations WHERE app_id = $1 AND conversation_id = $2",
    )
    .bind(app)
    .bind(cid)
    .fetch_optional(pool)
    .await
    .unwrap()?;
    let members = sqlx::query(
        "SELECT user_id, COALESCE(last_read_seq, 0) AS last_read_seq, \
                COALESCE(unread_count, 0) AS unread_count \
         FROM conversation_participants WHERE app_id = $1 AND conversation_id = $2 \
         ORDER BY user_id",
    )
    .bind(app)
    .bind(cid)
    .fetch_all(pool)
    .await
    .unwrap()
    .into_iter()
    .map(|row| {
        (
            row.get::<String, _>("user_id"),
            row.get::<i64, _>("last_read_seq"),
            row.get::<i32, _>("unread_count"),
        )
    })
    .collect();
    Some(ConversationState {
        last_message_seq: row.get("last_message_seq"),
        members,
    })
}

fn members(rows: &[(&str, i64, i32)]) -> Vec<(String, i64, i32)> {
    rows.iter()
        .map(|(user, read, unread)| (user.to_string(), *read, *unread))
        .collect()
}

fn app_headers(app: Option<&str>) -> HashMap<String, String> {
    app.map(|app| HashMap::from([("x-app-id".to_string(), app.to_string())]))
        .unwrap_or_default()
}

/// `TOPIC_MESSAGE_CREATED` 上的消息本体：信封直接装 Message，应用在信封头（与
/// `MqPushRepository` 的写法一致）。
fn message_created(envelope_app: Option<&str>, seq: u64, sender: &str) -> Vec<u8> {
    MqEnvelope {
        envelope_id: format!("env-{seq}"),
        conversation_id: CID.to_string(),
        seq,
        payload_kind: MqPayloadKind::Message as i32,
        headers: app_headers(envelope_app),
        payload: Some(mq_envelope::Payload::Message(Message {
            server_id: format!("{CID}-{seq}"),
            conversation_id: CID.to_string(),
            conversation_seq: seq,
            sender_id: sender.to_string(),
            status: 2,
            ..Default::default()
        })),
        ..Default::default()
    }
    .encode_to_vec()
}

/// `TOPIC_MESSAGE_EVENTS` 上的已读事件。
fn read_receipt(envelope_app: Option<&str>, user: &str, read_seq: u64) -> Vec<u8> {
    MqEnvelope {
        envelope_id: format!("read-{user}-{read_seq}"),
        conversation_id: CID.to_string(),
        payload_kind: MqPayloadKind::Event as i32,
        headers: app_headers(envelope_app),
        payload: Some(mq_envelope::Payload::Event(Event {
            conversation_id: CID.to_string(),
            r#type: EventType::EventReadReceipt as i32,
            event_id: format!("read-{user}-{read_seq}"),
            payload: Some(event::Payload::Read(ReadReceiptEvent {
                conversation_id: CID.to_string(),
                read_seq,
                user_id: user.to_string(),
                message_ids: Vec::new(),
                read_at: None,
            })),
            ..Default::default()
        })),
        ..Default::default()
    }
    .encode_to_vec()
}

/// `TOPIC_CONVERSATION_ENSURE` 上的会话确保事件（与 message-ingest 的发布方同形：载荷与信封头
/// 都用 `app_id`）。
fn conversation_ensure(app: Option<&str>, cid: &str) -> Vec<u8> {
    let payload = serde_json::json!({
        "app_id": app.unwrap_or_default(),
        "conversation_type": 1,
        "business_type": "",
        "participants": [ALICE, BOB],
        "channel_id": "",
    });
    let headers = app
        .map(|app| HashMap::from([("app_id".to_string(), app.to_string())]))
        .unwrap_or_default();
    MqEnvelope {
        envelope_id: format!("ensure-{cid}"),
        conversation_id: cid.to_string(),
        payload_kind: MqPayloadKind::Event as i32,
        headers,
        persistence_only: true,
        payload: Some(mq_envelope::Payload::Event(Event {
            conversation_id: cid.to_string(),
            r#type: EventType::EventCustom as i32,
            event_id: format!("ensure-{cid}"),
            payload: Some(event::Payload::Custom(CustomEvent {
                namespace: "flare.core".to_string(),
                name: "conversation.ensure".to_string(),
                version: "1".to_string(),
                payload: serde_json::to_vec(&payload).unwrap(),
                attributes: HashMap::new(),
            })),
            ..Default::default()
        })),
        ..Default::default()
    }
    .encode_to_vec()
}

fn handler(
    pool: &PgPool,
) -> ConversationEventHandler<PostgresConversationRepository, RedisPresenceRepository> {
    let presence = Arc::new(RedisPresenceRepository::new(
        Arc::new(redis::Client::open("redis://127.0.0.1:9/").unwrap()),
        PRESENCE_PREFIX.to_string(),
    ));
    let domain = Domain::new(
        Arc::new(PostgresConversationRepository::new(
            Arc::new(pool.clone()),
            test_settings(),
        )),
        presence,
    );
    ConversationEventHandler::new(Arc::new(domain))
}

fn assert_rejected(result: flare_im_server_runtime::error::Result<()>, what: &str) {
    let error = result.expect_err(what);
    assert_eq!(
        error.code(),
        Some(ErrorCode::MessageFormatError),
        "{what}: {error}"
    );
}

#[tokio::test]
#[ignore = "requires FLARE_CORE_CONVERSATION_TEST_DATABASE_URL pointing at a disposable PostgreSQL"]
async fn each_app_conversation_follows_only_its_own_events() {
    let url = std::env::var(ENV_DATABASE_URL)
        .unwrap_or_else(|_| panic!("set {ENV_DATABASE_URL} to a disposable PostgreSQL instance"));
    let (admin, pool, schema) = isolated_schema(&url).await;

    // 两个应用：同一 user_id 对、同一会话 ID，会话行 last_message_seq 为 NULL（栈上的真实形态）。
    seed_conversation(&pool, APP_ZERO, CID, None, &[ALICE, BOB]).await;
    seed_conversation(&pool, APP_B, CID, None, &[ALICE, BOB]).await;
    seed_messages(&pool, APP_ZERO, CID, ALICE, &[1, 2]).await;
    seed_messages(&pool, APP_B, CID, ALICE, &[1, 2, 3, 4, 5]).await;
    let untouched = ConversationState {
        last_message_seq: None,
        members: members(&[(ALICE, 0, 0), (BOB, 0, 0)]),
    };
    let handler = handler(&pool);

    // 1. 应用 B 的消息事件（信封头与传输层消息头都声明 B）：只推进 B。
    handler
        .handle_message_event(&message_created(Some(APP_B), 5, ALICE), Some(APP_B))
        .await
        .expect("app B message event");
    let mut replay = MqEnvelope::decode(message_created(Some(APP_B), 5, ALICE).as_slice())
        .expect("decode original message envelope");
    let Some(mq_envelope::Payload::Message(message)) = replay.payload.take() else {
        panic!("expected the original message");
    };
    replay.envelope_id = "recreated-envelope".into();
    replay.payload_kind = MqPayloadKind::Event as i32;
    replay.payload = Some(mq_envelope::Payload::Event(Event {
        event_id: "inline-message-event".into(),
        r#type: EventType::EventMessage as i32,
        conversation_id: CID.into(),
        conversation_seq: 5,
        payload: Some(event::Payload::Message(message)),
        ..Default::default()
    }));
    handler
        .handle_message_event(&replay.encode_to_vec(), Some(APP_B))
        .await
        .expect("same message in an event envelope");
    let b_after_message = ConversationState {
        last_message_seq: Some(5),
        members: members(&[(ALICE, 0, 0), (BOB, 0, 1)]),
    };
    assert_eq!(
        state(&pool, APP_B, CID).await,
        Some(b_after_message.clone())
    );
    assert_eq!(
        state(&pool, APP_ZERO, CID).await,
        Some(untouched.clone()),
        "app B's message event must not touch app 0's conversation with the same id"
    );

    // 2. 应用 B 的已读回执（只有信封头声明 B）：只推进 B 的 bob。
    handler
        .handle_message_event(&read_receipt(Some(APP_B), BOB, 5), None)
        .await
        .expect("app B read receipt");
    let b_after_read = ConversationState {
        last_message_seq: Some(5),
        members: members(&[(ALICE, 0, 0), (BOB, 5, 0)]),
    };
    assert_eq!(state(&pool, APP_B, CID).await, Some(b_after_read.clone()));
    assert_eq!(
        state(&pool, APP_ZERO, CID).await,
        Some(untouched.clone()),
        "app B's read receipt must not move app 0's read cursor"
    );

    // 3. 应用 0 的消息事件（只有传输层消息头声明 0）：只推进应用 0，B 不动。
    handler
        .handle_message_event(&message_created(None, 2, ALICE), Some(APP_ZERO))
        .await
        .expect("app 0 message event");
    let zero_after_message = ConversationState {
        last_message_seq: Some(2),
        members: members(&[(ALICE, 0, 0), (BOB, 0, 1)]),
    };
    assert_eq!(
        state(&pool, APP_ZERO, CID).await,
        Some(zero_after_message.clone())
    );
    assert_eq!(state(&pool, APP_B, CID).await, Some(b_after_read.clone()));

    // 4. 没有任何应用声明：拒绝，两个应用都不写（以前落到应用 0）。
    assert_rejected(
        handler
            .handle_message_event(&message_created(None, 9, ALICE), None)
            .await,
        "appless message event",
    );
    assert_rejected(
        handler
            .handle_message_event(&read_receipt(None, BOB, 2), Some("  "))
            .await,
        "appless read receipt",
    );
    // 5. 信封头与传输层消息头不一致：拒绝，不挑其中一个。
    assert_rejected(
        handler
            .handle_message_event(&read_receipt(Some(APP_B), BOB, 2), Some(APP_ZERO))
            .await,
        "conflicting read receipt",
    );
    assert_eq!(
        state(&pool, APP_ZERO, CID).await,
        Some(zero_after_message.clone())
    );
    assert_eq!(state(&pool, APP_B, CID).await, Some(b_after_read.clone()));

    // 6. 会话确保：载荷声明 B 的只建在 B；什么都没声明的拒绝，不建在应用 0。
    handler
        .handle_conversation_ensure(&conversation_ensure(Some(APP_B), ENSURE_B), None)
        .await
        .expect("app B ensure");
    assert!(state(&pool, APP_B, ENSURE_B).await.is_some());
    assert_eq!(state(&pool, APP_ZERO, ENSURE_B).await, None);
    assert_rejected(
        handler
            .handle_conversation_ensure(&conversation_ensure(None, ENSURE_NONE), None)
            .await,
        "appless ensure",
    );
    assert_rejected(
        handler
            .handle_conversation_ensure(
                &conversation_ensure(Some(APP_B), ENSURE_CONFLICT),
                Some(APP_ZERO),
            )
            .await,
        "conflicting ensure",
    );
    let created: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM conversations WHERE conversation_id = ANY($1)")
            .bind(vec![ENSURE_NONE, ENSURE_CONFLICT])
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(
        created, 0,
        "rejected ensure events must not create anything"
    );

    drop_schema(admin, pool, &schema).await;
}

#[tokio::test]
#[ignore = "requires FLARE_CORE_CONVERSATION_TEST_DATABASE_URL pointing at a disposable PostgreSQL"]
async fn backfill_raises_last_message_seq_per_app_and_is_idempotent() {
    let url = std::env::var(ENV_DATABASE_URL)
        .unwrap_or_else(|_| panic!("set {ENV_DATABASE_URL} to a disposable PostgreSQL instance"));
    let (admin, pool, schema) = isolated_schema(&url).await;

    // 同 ID 会话在两个应用各有不同的消息尾；B 另有一个列已大于剩余消息的会话（清除过历史）、
    // 一个没有消息的会话。
    seed_conversation(&pool, APP_ZERO, CID, None, &[ALICE, BOB]).await;
    seed_conversation(&pool, APP_B, CID, None, &[ALICE, BOB]).await;
    seed_conversation(&pool, APP_B, "PURGED-B", Some(9), &[ALICE, BOB]).await;
    seed_conversation(&pool, APP_B, "EMPTY-B", None, &[ALICE, BOB]).await;
    seed_messages(&pool, APP_ZERO, CID, ALICE, &[1, 2, 3]).await;
    seed_messages(&pool, APP_B, CID, ALICE, &[1, 2, 3, 4, 5, 6, 7]).await;
    seed_messages(&pool, APP_B, "PURGED-B", ALICE, &[3, 4]).await;

    let script = backfill_script();
    let first = sqlx::raw_sql(sqlx::AssertSqlSafe(script.as_str()))
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(
        first.rows_affected(),
        2,
        "two NULL conversations backfilled"
    );

    let seq = |app: &'static str, cid: &'static str| {
        let pool = pool.clone();
        async move {
            sqlx::query_scalar::<_, Option<i64>>(
                "SELECT last_message_seq FROM conversations WHERE app_id = $1 AND conversation_id = $2",
            )
            .bind(app)
            .bind(cid)
            .fetch_one(&pool)
            .await
            .unwrap()
        }
    };
    assert_eq!(seq(APP_ZERO, CID).await, Some(3));
    assert_eq!(seq(APP_B, CID).await, Some(7));
    assert_eq!(seq(APP_B, "PURGED-B").await, Some(9), "never lowered");
    assert_eq!(seq(APP_B, "EMPTY-B").await, None, "no messages, no value");
    // 成员行不在回填范围内。
    assert_eq!(
        state(&pool, APP_B, CID).await.unwrap().members,
        members(&[(ALICE, 0, 0), (BOB, 0, 0)])
    );

    let second = sqlx::raw_sql(sqlx::AssertSqlSafe(script.as_str()))
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(second.rows_affected(), 0, "rerun changes nothing");
    assert_eq!(seq(APP_B, CID).await, Some(7));

    drop_schema(admin, pool, &schema).await;
}
