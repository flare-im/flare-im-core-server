//! 用户级通知设置与会话通知订阅者的真库校验：版本化写入、批量读的默认值、`notify_all` 经会话
//! 设置写入后进入订阅者列表、订阅者分页与 5000 上限之前的令牌。
//!
//! 需要 `FLARE_CORE_CONVERSATION_TEST_DATABASE_URL`（任意可建 schema 的 PostgreSQL）。用例标了
//! `#[ignore]`：默认的 `cargo test` 只记为 ignored，`-- --ignored` 显式运行时变量必须已设置。
//! 表结构取自 `initial/schema.sql`，建在独立 schema 里，跑完整个删掉。

use std::sync::Arc;

use chrono::{DateTime, TimeZone, Utc};
use flare_im_server_runtime::context::{ActorContext, ActorType, Context};
use flare_im_server_runtime::error::ErrorCode;
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;

use crate::domain::read_repo::NotificationSettingsReadRepository;
use crate::domain::write_repo::ConversationWriteRepository;
use crate::domain::write_repo::NotificationSettingsWriteRepository;
use crate::domain::{
    ConflictResolutionPolicy, ConversationDomainConfig, ConversationPolicy, MultiDeviceAlertPolicy,
    NotificationPreview, QuietHours, SubscriberCursor, UpdateConversationUserSettingsPatch,
    UserNotificationSettings, UserNotificationSettingsPatch,
};
use crate::infrastructure::adapters::presence_redis::RedisPresenceRepository;
use crate::infrastructure::postgres_write::{
    PostgresConversationRepository, PostgresConversationSettings,
};

type Commands = crate::application::handlers::ConversationCommandHandler<
    crate::infrastructure::postgres_write::PostgresConversationRepository,
    crate::infrastructure::adapters::presence_redis::RedisPresenceRepository,
>;
type Queries = crate::application::handlers::ConversationQueryHandler<
    crate::infrastructure::postgres_write::PostgresConversationRepository,
    crate::infrastructure::adapters::presence_redis::RedisPresenceRepository,
    crate::infrastructure::adapters::storage_reader_grpc::StorageReaderClient,
>;

/// 通知设置的读写两侧：写经命令处理器，读经查询处理器。
struct Domain {
    commands: Commands,
    queries: Queries,
}

const ENV_DATABASE_URL: &str = "FLARE_CORE_CONVERSATION_TEST_DATABASE_URL";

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
    let schema = format!("conv_notify_{}", uuid::Uuid::new_v4().simple());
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
        create_table(&baseline, "conversation_participants"),
        baseline
            .lines()
            .filter(|line| {
                line.contains("idx_conversation_participants_conv_joined ON")
                    || line.contains("idx_conversation_participants_notify_all ON")
            })
            .collect::<Vec<_>>()
            .join("\n"),
        create_table(&baseline, "user_notification_settings"),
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

fn at(seconds: i64) -> DateTime<Utc> {
    Utc.timestamp_opt(1_750_000_000 + seconds, 0)
        .single()
        .unwrap()
}

async fn conversation(pool: &PgPool, app: &str, id: &str) {
    sqlx::query(
        "INSERT INTO conversations (app_id, conversation_id, conversation_type, display_name, \
         lifecycle_state, created_at, updated_at) VALUES ($1, $2, 2, $2, 'active', $3, $3)",
    )
    .bind(app)
    .bind(id)
    .bind(at(0))
    .execute(pool)
    .await
    .unwrap();
}

/// 一个成员行：`notify_all`、免打扰、仅 @我、已退出、隐藏了会话。
#[derive(Clone, Copy, Default)]
struct Member {
    notify_all: bool,
    muted: bool,
    mention_only: bool,
    quit: bool,
    hidden: bool,
}

async fn member(pool: &PgPool, app: &str, conversation_id: &str, user: &str, row: Member) {
    sqlx::query(
        "INSERT INTO conversation_participants (app_id, conversation_id, user_id, roles, \
         joined_at, muted, mention_only, notify_all, quit_at, is_deleted) \
         VALUES ($1, $2, $3, ARRAY['member'], $4, $5, $6, $7, $8, $9)",
    )
    .bind(app)
    .bind(conversation_id)
    .bind(user)
    .bind(at(1))
    .bind(row.muted)
    .bind(row.mention_only)
    .bind(row.notify_all)
    .bind(row.quit.then(|| at(9)))
    .bind(row.hidden)
    .execute(pool)
    .await
    .unwrap();
}

fn user(app: &str, user: &str) -> Context {
    Context::with_request_id("req-notify")
        .with_app_id(app)
        .with_user_id(user)
}

fn service(app: &str) -> Context {
    Context::with_request_id("req-notify")
        .with_app_id(app)
        .with_actor(ActorContext::new("flare-push-server").with_type(ActorType::Service))
}

fn domain(repo: Arc<PostgresConversationRepository>) -> Domain {
    let presence = Arc::new(RedisPresenceRepository::new(
        Arc::new(redis::Client::open("redis://127.0.0.1:9/").unwrap()),
        "test:presence".into(),
    ));
    Domain {
        commands: Commands::new(repo.clone(), presence.clone()),
        queries: Queries::new(repo, presence, None, ConversationDomainConfig::default()),
    }
}

fn quiet(start: u32, end: u32) -> QuietHours {
    QuietHours {
        start_minute: start,
        end_minute: end,
        weekdays: 0b001_1111,
        allow_mentions: true,
    }
}

fn patch(
    quiet_hours: Option<QuietHours>,
    clear: bool,
    preview: Option<i32>,
    multi_device: Option<i32>,
    base: u64,
) -> UserNotificationSettingsPatch {
    UserNotificationSettingsPatch::from_request(
        quiet_hours,
        clear,
        preview,
        multi_device,
        Default::default(),
        base,
    )
    .unwrap()
}

#[tokio::test]
#[ignore = "requires FLARE_CORE_CONVERSATION_TEST_DATABASE_URL pointing at a disposable PostgreSQL"]
async fn switches_persist_across_insert_version_check_and_upsert() {
    let url = std::env::var(ENV_DATABASE_URL)
        .unwrap_or_else(|_| panic!("set {ENV_DATABASE_URL} to a disposable PostgreSQL instance"));
    let (admin, pool, schema) = isolated_schema(&url).await;
    let repo = Arc::new(PostgresConversationRepository::new(
        Arc::new(pool.clone()),
        test_settings(),
    ));
    let alice = user("app-a", "alice");
    // 三个独立补丁既走版本检查也走无版本的 upsert。
    for (switches, base, version, expected) in [
        ((Some(false), None, None), 0, 1, (false, true, true)),
        ((None, Some(false), None), 0, 2, (false, false, true)),
        ((None, None, Some(false)), 2, 3, (false, false, false)),
    ] {
        let mut updates =
            crate::domain::aggregate::notification_settings::NotificationSwitchesPatch::default();
        (updates.foreground_alerts, updates.sound, updates.vibration) = switches;
        let change =
            UserNotificationSettingsPatch::from_request(None, false, None, None, updates, base)
                .unwrap();
        let result = repo
            .update_user_notification_settings(&alice, "alice", &change)
            .await
            .unwrap();
        assert_eq!(
            (result.foreground_alerts, result.sound, result.vibration),
            expected
        );
        assert_eq!(result.settings_version, version);
        assert_eq!(result.preview, NotificationPreview::Unspecified);
        assert_eq!(
            repo.get_user_notification_settings(&alice, "alice")
                .await
                .unwrap(),
            Some(result)
        );
    }

    drop_schema(admin, pool, &schema).await;
}

#[tokio::test]
#[ignore = "requires FLARE_CORE_CONVERSATION_TEST_DATABASE_URL pointing at a disposable PostgreSQL"]
async fn user_notification_settings_are_versioned_partial_writes() {
    let url = std::env::var(ENV_DATABASE_URL)
        .unwrap_or_else(|_| panic!("set {ENV_DATABASE_URL} to a disposable PostgreSQL instance"));
    let (admin, pool, schema) = isolated_schema(&url).await;
    let repo = Arc::new(PostgresConversationRepository::new(
        Arc::new(pool.clone()),
        test_settings(),
    ));
    let domain = domain(repo.clone());
    let alice = user("app-a", "alice");

    // 从没设置过：仓储没有行，领域给默认值。
    assert_eq!(
        repo.get_user_notification_settings(&alice, "alice")
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        domain
            .queries
            .get_user_notification_settings(&alice, "alice")
            .await
            .unwrap(),
        UserNotificationSettings::default()
    );

    // 没存过的用户带非 0 的基准版本：冲突，不插入。
    let error = repo
        .update_user_notification_settings(&alice, "alice", &patch(None, false, Some(3), None, 1))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Some(ErrorCode::HttpConflict));
    assert_eq!(
        repo.get_user_notification_settings(&alice, "alice")
            .await
            .unwrap(),
        None
    );

    // 第一次写入：以默认值为底，版本 1。
    let first = domain
        .commands
        .update_user_notification_settings(
            &alice,
            "alice",
            &patch(Some(quiet(22 * 60, 7 * 60)), false, None, None, 0),
        )
        .await
        .unwrap();
    assert_eq!(
        first,
        UserNotificationSettings {
            quiet_hours: Some(quiet(22 * 60, 7 * 60)),
            preview: NotificationPreview::Unspecified,
            multi_device: MultiDeviceAlertPolicy::Unspecified,
            settings_version: 1,
            ..Default::default()
        }
    );

    // 只改预览：勿扰时段保留，版本加一。
    let second = repo
        .update_user_notification_settings(&alice, "alice", &patch(None, false, Some(2), None, 1))
        .await
        .unwrap();
    assert_eq!(second.quiet_hours, Some(quiet(22 * 60, 7 * 60)));
    assert_eq!(second.preview, NotificationPreview::SenderOnly);
    assert_eq!(second.settings_version, 2);

    // 过期的基准版本：冲突，什么都不改。
    let error = repo
        .update_user_notification_settings(&alice, "alice", &patch(None, true, None, Some(2), 1))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Some(ErrorCode::HttpConflict));
    assert_eq!(
        repo.get_user_notification_settings(&alice, "alice")
            .await
            .unwrap(),
        Some(second.clone())
    );

    // 版本相符：取消勿扰、改多端策略。
    let third = repo
        .update_user_notification_settings(&alice, "alice", &patch(None, true, None, Some(2), 2))
        .await
        .unwrap();
    assert_eq!(
        third,
        UserNotificationSettings {
            quiet_hours: None,
            preview: NotificationPreview::SenderOnly,
            multi_device: MultiDeviceAlertPolicy::Immediate,
            settings_version: 3,
            ..Default::default()
        }
    );

    // 同一用户在别的应用是另一份设置。
    assert_eq!(
        repo.get_user_notification_settings(&user("app-b", "alice"), "alice")
            .await
            .unwrap(),
        None
    );

    drop_schema(admin, pool, &schema).await;
}

#[tokio::test]
#[ignore = "requires FLARE_CORE_CONVERSATION_TEST_DATABASE_URL pointing at a disposable PostgreSQL"]
async fn a_batch_read_answers_every_user_in_order_with_defaults() {
    let url = std::env::var(ENV_DATABASE_URL)
        .unwrap_or_else(|_| panic!("set {ENV_DATABASE_URL} to a disposable PostgreSQL instance"));
    let (admin, pool, schema) = isolated_schema(&url).await;
    let repo = Arc::new(PostgresConversationRepository::new(
        Arc::new(pool.clone()),
        test_settings(),
    ));
    let domain = domain(repo.clone());
    repo.update_user_notification_settings(
        &user("app-a", "bob"),
        "bob",
        &patch(None, false, Some(3), None, 0),
    )
    .await
    .unwrap();
    // 另一个应用的同名用户不能混进来。
    repo.update_user_notification_settings(
        &user("app-b", "carol"),
        "carol",
        &patch(None, false, None, Some(3), 0),
    )
    .await
    .unwrap();

    let users = vec!["carol".to_string(), "bob".to_string(), "ghost".to_string()];
    let stored = repo
        .batch_get_user_notification_settings(&service("app-a"), &users)
        .await
        .unwrap();
    assert_eq!(stored.len(), 1);
    assert_eq!(stored[0].0, "bob");

    let answered = domain
        .queries
        .batch_get_user_notification_settings(&service("app-a"), &users)
        .await
        .unwrap();
    assert_eq!(
        answered
            .iter()
            .map(|(id, _)| id.as_str())
            .collect::<Vec<_>>(),
        ["carol", "bob", "ghost"]
    );
    assert_eq!(answered[0].1, UserNotificationSettings::default());
    assert_eq!(answered[1].1.preview, NotificationPreview::Hidden);
    assert_eq!(answered[1].1.settings_version, 1);
    assert_eq!(answered[2].1, UserNotificationSettings::default());

    drop_schema(admin, pool, &schema).await;
}

#[tokio::test]
#[ignore = "requires FLARE_CORE_CONVERSATION_TEST_DATABASE_URL pointing at a disposable PostgreSQL"]
async fn notify_all_round_trips_through_conversation_settings_into_the_subscriber_list() {
    let url = std::env::var(ENV_DATABASE_URL)
        .unwrap_or_else(|_| panic!("set {ENV_DATABASE_URL} to a disposable PostgreSQL instance"));
    let (admin, pool, schema) = isolated_schema(&url).await;
    conversation(&pool, "app-a", "2G1").await;
    conversation(&pool, "app-b", "2G1").await;
    member(&pool, "app-a", "2G1", "alice", Member::default()).await;
    let on = Member {
        notify_all: true,
        ..Member::default()
    };
    member(&pool, "app-a", "2G1", "dave", on).await;
    member(&pool, "app-a", "2G1", "carol", on).await;
    // 开了 notify_all 但免打扰、仅 @我、已退出、隐藏了会话的都不列。
    let muted = Member { muted: true, ..on };
    let mention_only = Member {
        mention_only: true,
        ..on
    };
    let quit = Member { quit: true, ..on };
    let hidden = Member { hidden: true, ..on };
    for (name, row) in [
        ("erin", muted),
        ("frank", mention_only),
        ("grace", quit),
        ("heidi", hidden),
    ] {
        member(&pool, "app-a", "2G1", name, row).await;
    }
    // 别的应用里同一个会话 ID 的订阅者不能混进来。
    member(&pool, "app-b", "2G1", "bob", on).await;
    let repo = Arc::new(PostgresConversationRepository::new(
        Arc::new(pool.clone()),
        test_settings(),
    ));
    let domain = domain(repo.clone());
    let push = service("app-a");

    let first = domain
        .queries
        .list_notification_subscribers(&push, "2G1", &SubscriberCursor::default(), 1000)
        .await
        .unwrap();
    assert_eq!(first.user_ids, ["carol", "dave"]);
    assert_eq!(first.next_page_token, None);
    assert!(!first.truncated);

    // alice 在会话设置里打开 notify_all：返回值带出来，并进入订阅者列表。
    let settings = repo
        .update_user_settings(
            &user("app-a", "alice"),
            &UpdateConversationUserSettingsPatch {
                conversation_id: "2G1".into(),
                is_mention_only: None,
                is_pinned: None,
                is_muted: None,
                is_archived: None,
                draft: None,
                base_settings_version: 0,
                clear_history_through_seq: None,
                notify_all: Some(true),
            },
        )
        .await
        .unwrap();
    assert!(settings.notify_all);
    assert_eq!(settings.settings_version, 1);

    // 一页一个：令牌接着上一页的最后一个往后取。
    let page = domain
        .queries
        .list_notification_subscribers(&push, "2G1", &SubscriberCursor::default(), 1)
        .await
        .unwrap();
    assert_eq!(page.user_ids, ["alice"]);
    let token = page.next_page_token.expect("more subscribers");
    let page = domain
        .queries
        .list_notification_subscribers(&push, "2G1", &SubscriberCursor::parse(&token).unwrap(), 1)
        .await
        .unwrap();
    assert_eq!(page.user_ids, ["carol"]);
    let token = page.next_page_token.expect("more subscribers");
    let page = domain
        .queries
        .list_notification_subscribers(&push, "2G1", &SubscriberCursor::parse(&token).unwrap(), 1)
        .await
        .unwrap();
    assert_eq!(page.user_ids, ["dave"]);
    assert_eq!(page.next_page_token, None);

    // 关掉之后不再是订阅者；其余个人设置没被这次写入改动。
    let settings = repo
        .update_user_settings(
            &user("app-a", "alice"),
            &UpdateConversationUserSettingsPatch {
                conversation_id: "2G1".into(),
                is_mention_only: None,
                is_pinned: None,
                is_muted: None,
                is_archived: None,
                draft: None,
                base_settings_version: 1,
                clear_history_through_seq: None,
                notify_all: Some(false),
            },
        )
        .await
        .unwrap();
    assert!(!settings.notify_all);
    assert!(!settings.is_muted);
    assert_eq!(settings.settings_version, 2);
    assert_eq!(
        repo.list_notification_subscribers(&push, "2G1", None, 10)
            .await
            .unwrap(),
        ["carol", "dave"]
    );

    drop_schema(admin, pool, &schema).await;
}
