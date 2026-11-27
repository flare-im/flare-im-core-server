//! The conversation head on PostgreSQL (`MessageStorage::get_conversation_message_head`, behind
//! `StorageReaderService.GetConversationMessageHead`): a conversation with no messages or events has
//! no head (the RPC answers `max_seq = 0`), and a stored message is read within the caller's tenant
//! only. Needs `FLARE_CORE_STORAGE_TEST_DATABASE_URL` naming a disposable `flare_c2_*` database
//! (`deploy/init.sql` or `initial/schema.sql`); it writes and then deletes rows of two random tenants.
use std::sync::Arc;

use sqlx::PgPool;

use super::optimized_postgres_store::OptimizedPostgresMessageStorageImpl;
use super::postgres_base::PostgresBaseStorage;
use crate::domain::repository::MessageStorage;

const ENV_DATABASE_URL: &str = "FLARE_CORE_STORAGE_TEST_DATABASE_URL";

#[tokio::test]
#[ignore = "needs FLARE_CORE_STORAGE_TEST_DATABASE_URL (a disposable flare_c2_* database from deploy/init.sql or initial/schema.sql)"]
async fn an_empty_conversation_has_no_head_and_heads_stay_in_the_tenant() {
    let url = std::env::var(ENV_DATABASE_URL).expect(ENV_DATABASE_URL);
    let database = url.rsplit('/').next().unwrap_or_default();
    assert!(
        database.starts_with("flare_c2_"),
        "refusing a database that is not a disposable flare_c2_* one"
    );
    let pool = PgPool::connect(&url).await.unwrap();
    let suffix = &uuid::Uuid::new_v4().simple().to_string()[..12];
    let tenant = format!("hed{suffix}");
    let other_tenant = format!("hex{suffix}");
    sqlx::query(
        "INSERT INTO messages (tenant_id, server_id, conversation_id, client_msg_id, sender_id, \
         seq, conversation_type, message_type, content) \
         VALUES ($1, 'm-foreign', '2-group', 'client-m-foreign', 'alice', 5, 2, 1, ''::bytea)",
    )
    .bind(&other_tenant)
    .execute(&pool)
    .await
    .unwrap();

    let storage = OptimizedPostgresMessageStorageImpl::new(
        PostgresBaseStorage {
            pool: pool.clone(),
            cache: None,
        },
        None,
        None,
    );
    let ctx: flare_im_core_contracts::Ctx =
        Arc::new(flare_im_server_runtime::Context::with_request_id("head").with_tenant_id(&tenant));
    // The same conversation id holds a message of another tenant only: this tenant sees no head.
    assert!(
        storage
            .get_conversation_message_head(&ctx, "2-group")
            .await
            .unwrap()
            .is_none()
    );
    let other: flare_im_core_contracts::Ctx = Arc::new(
        flare_im_server_runtime::Context::with_request_id("head").with_tenant_id(&other_tenant),
    );
    let head = storage
        .get_conversation_message_head(&other, "2-group")
        .await
        .unwrap()
        .expect("the stored message is the head");
    assert_eq!(head.max_seq, 5);
    assert_eq!(head.last_message_id, "m-foreign");

    for tenant in [&tenant, &other_tenant] {
        sqlx::query("DELETE FROM messages WHERE tenant_id = $1")
            .bind(tenant)
            .execute(&pool)
            .await
            .unwrap();
    }
    pool.close().await;
}
