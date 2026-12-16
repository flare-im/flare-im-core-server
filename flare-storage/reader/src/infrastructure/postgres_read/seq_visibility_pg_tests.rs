//! One message read by seq on behalf of a user (`MessageStorage::query_messages_by_seq` with a
//! `user_id`, the read Media uses to check the message an attachment is named through): a user
//! without a participant row, before their history floor or past a clear point gets nothing.
//! Needs `FLARE_CORE_STORAGE_TEST_DATABASE_URL` naming a disposable `flare_c2_*` database
//! (`initial/schema.sql`); it writes and then deletes rows of one random app only.
use std::sync::Arc;

use sqlx::PgPool;

use super::PgMessageStorage;
use super::base::PostgresBaseStorage;
use crate::domain::read_repo::MessageStorage;

const ENV_DATABASE_URL: &str = "FLARE_CORE_STORAGE_TEST_DATABASE_URL";

#[tokio::test]
#[ignore = "needs FLARE_CORE_STORAGE_TEST_DATABASE_URL (a disposable flare_c2_* database from initial/schema.sql)"]
async fn a_single_seq_read_shows_a_message_only_to_participants_past_their_floor() {
    let url = std::env::var(ENV_DATABASE_URL).expect(ENV_DATABASE_URL);
    let database = url.rsplit('/').next().unwrap_or_default();
    assert!(
        database.starts_with("flare_c2_"),
        "refusing a database that is not a disposable flare_c2_* one"
    );
    let pool = PgPool::connect(&url).await.unwrap();
    let app = format!("sqv{}", &uuid::Uuid::new_v4().simple().to_string()[..12]);
    let conversation = format!("2-{app}");
    sqlx::query(
        "INSERT INTO conversations (app_id, conversation_id, conversation_type) VALUES ($1, $2, 2)",
    )
    .bind(&app)
    .bind(&conversation)
    .execute(&pool)
    .await
    .unwrap();
    for seq in 1..=3_i64 {
        sqlx::query(
            "INSERT INTO messages (app_id, server_id, conversation_id, client_msg_id, sender_id, \
             seq, conversation_type, message_type, content) \
             VALUES ($1, $2, $3, $2, 'alice', $4, 2, 1, ''::bytea)",
        )
        .bind(&app)
        .bind(format!("m-{seq}"))
        .bind(&conversation)
        .bind(seq)
        .execute(&pool)
        .await
        .unwrap();
    }
    // bob sees everything; dave joined with a floor at seq 2; carol has no participant row.
    for (user, floor) in [("bob", 0_i64), ("dave", 2)] {
        sqlx::query(
            "INSERT INTO conversation_participants (app_id, conversation_id, user_id, visible_from_seq) \
             VALUES ($1, $2, $3, $4)",
        )
        .bind(&app)
        .bind(&conversation)
        .bind(user)
        .bind(floor)
        .execute(&pool)
        .await
        .unwrap();
    }

    let storage = PgMessageStorage::new(
        PostgresBaseStorage {
            pool: pool.clone(),
            cache: None,
        },
        None,
        None,
    );
    let ctx: flare_im_core_contracts::Ctx =
        Arc::new(flare_im_server_runtime::Context::with_request_id("seq").with_app_id(&app));
    let seq_two = |user: &'static str| {
        let (storage, ctx, conversation) = (&storage, &ctx, &conversation);
        async move {
            storage
                .query_messages_by_seq(ctx, conversation, Some(user), 1, Some(3), 1, false)
                .await
                .unwrap()
                .into_iter()
                .map(|message| message.server_id)
                .collect::<Vec<_>>()
        }
    };
    assert_eq!(seq_two("bob").await, ["m-2"]);
    assert!(seq_two("carol").await.is_empty());
    assert!(seq_two("dave").await.is_empty());
    sqlx::query(
        "UPDATE conversation_participants SET history_cleared_through_seq = 2 \
         WHERE app_id = $1 AND user_id = 'bob'",
    )
    .bind(&app)
    .execute(&pool)
    .await
    .unwrap();
    assert!(seq_two("bob").await.is_empty());

    for table in ["messages", "conversations"] {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DELETE FROM {table} WHERE app_id = $1"
        )))
        .bind(&app)
        .execute(&pool)
        .await
        .unwrap();
    }
    pool.close().await;
}
