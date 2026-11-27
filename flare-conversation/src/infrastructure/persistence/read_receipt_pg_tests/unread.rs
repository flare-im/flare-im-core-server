//! 未读：成员查找、撤回与删除对未读的影响。

use super::*;

/// The member lookup (the Orchestrator's operator check, the plugin resource bridge's members
/// check) keeps a member who hid the conversation (hiding only takes it off their list, so their
/// read receipts and reactions still go through) and drops one who left.
#[tokio::test]
#[ignore = "requires FLARE_CORE_CONVERSATION_TEST_DATABASE_URL pointing at a disposable PostgreSQL"]
pub(super) async fn the_member_lookup_keeps_who_hid_the_conversation_and_drops_who_left() {
    let url = std::env::var(ENV_DATABASE_URL)
        .unwrap_or_else(|_| panic!("set {ENV_DATABASE_URL} to a disposable PostgreSQL instance"));
    let (admin, pool, schema) = isolated_schema(&url).await;
    let group = generate_group_conversation_id("membership-g1");
    conversation(&pool, &group, 2).await;
    for user in ["alice", "bob", "erin"] {
        member(&pool, &group, user, 0, false, false).await;
    }
    member(&pool, &group, "frank", 0, false, true).await;
    let repo = Arc::new(PostgresConversationRepository::new(
        Arc::new(pool.clone()),
        test_config(),
    ));
    // The real hide path: what "delete conversation" does for one user.
    repo.delete_conversation(&user("erin"), &group, false)
        .await
        .unwrap();
    let handler = handler(repo);

    let asked = "erin,frank,bob,zed";
    assert_eq!(
        lookup(&handler, &orchestrator(), &group, "member_ids", asked)
            .await
            .unwrap(),
        ["bob", "erin"]
    );
    // A user caller must be a member by the same rule: Erin may look, Frank may not.
    assert_eq!(
        lookup(&handler, &user("erin"), &group, "member_ids", "alice")
            .await
            .unwrap(),
        ["alice"]
    );
    let error = lookup(&handler, &user("frank"), &group, "member_ids", "alice")
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::NotFound);
    for bad in ["", "bob,bob", "bob,,erin"] {
        let error = lookup(&handler, &orchestrator(), &group, "member_ids", bad)
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument, "{bad:?}");
    }

    drop(handler);
    drop_schema(admin, pool, &schema).await;
}

/// Unread per member, as stored and as the conversation list recounts it.
pub(super) async fn unread_of(
    pool: &PgPool,
    repo: &PostgresConversationRepository,
    cid: &str,
    reader: &str,
) -> (i32, i32) {
    let stored: i32 = sqlx::query_scalar(
        "SELECT COALESCE(unread_count, 0) FROM conversation_participants \
         WHERE tenant_id = $1 AND conversation_id = $2 AND user_id = $3",
    )
    .bind(TENANT)
    .bind(cid)
    .bind(reader)
    .fetch_one(pool)
    .await
    .unwrap();
    let listed = repo
        .load_bootstrap(&user(reader), &Default::default(), 0)
        .await
        .unwrap()
        .summaries
        .into_iter()
        .find(|summary| summary.conversation_id == cid)
        .map(|summary| summary.unread_count)
        .expect("the conversation is listed");
    (stored, listed)
}

/// A recalled or deleted message stops counting as unread, by proto `MessageStatus` (recalled 5,
/// deleted 6): the retraction recomputes the members who had not read it (whichever of Writer and
/// this consumer goes first), a repeat changes nothing, a partial read takes only live messages
/// off, the list's recount agrees, and a message that arrives already recalled adds nothing.
#[tokio::test]
#[ignore = "requires FLARE_CORE_CONVERSATION_TEST_DATABASE_URL pointing at a disposable PostgreSQL"]
pub(super) async fn recalled_and_deleted_messages_leave_the_unread_count() {
    let url = std::env::var(ENV_DATABASE_URL)
        .unwrap_or_else(|_| panic!("set {ENV_DATABASE_URL} to a disposable PostgreSQL instance"));
    let (admin, pool, schema) = isolated_schema(&url).await;
    let group = generate_group_conversation_id("unread-g1");
    conversation(&pool, &group, 2).await;
    for user in ["alice", "bob", "carol"] {
        member(&pool, &group, user, 0, false, false).await;
    }
    let repo = Arc::new(PostgresConversationRepository::new(
        Arc::new(pool.clone()),
        test_config(),
    ));
    let system = Context::with_request_id("req-unread").with_tenant_id(TENANT);
    for seq in 1..=4 {
        let id = format!("m{seq}");
        message(&pool, &group, &id, seq, "alice", SENT).await;
        repo.apply_message_event(&system, &group, "alice", seq, SENT)
            .await
            .unwrap();
    }
    assert_eq!(unread_of(&pool, &repo, &group, "bob").await, (4, 4));
    assert_eq!(unread_of(&pool, &repo, &group, "alice").await, (0, 0));

    // m2 recalled: Writer has already stored RECALLED.
    sqlx::query("UPDATE messages SET status = $1 WHERE tenant_id = $2 AND server_id = 'm2'")
        .bind(RECALLED)
        .bind(TENANT)
        .execute(&pool)
        .await
        .unwrap();
    repo.retract_message_unread(&system, &group, "m2")
        .await
        .unwrap();
    assert_eq!(unread_of(&pool, &repo, &group, "bob").await, (3, 3));
    // A redelivered recall changes no row (not even its update time).
    let stamp = || async {
        sqlx::query_scalar::<_, chrono::DateTime<chrono::Utc>>(
            "SELECT updated_at FROM conversation_participants \
             WHERE tenant_id = $1 AND conversation_id = $2 AND user_id = 'carol'",
        )
        .bind(TENANT)
        .bind(&group)
        .fetch_one(&pool)
        .await
        .unwrap()
    };
    let before = stamp().await;
    repo.retract_message_unread(&system, &group, "m2")
        .await
        .unwrap();
    assert_eq!(unread_of(&pool, &repo, &group, "carol").await, (3, 3));
    assert_eq!(stamp().await, before);

    // m3 deleted for everyone, handled before Writer stores DELETED.
    repo.retract_message_unread(&system, &group, "m3")
        .await
        .unwrap();
    assert_eq!(unread_of(&pool, &repo, &group, "bob").await.0, 2);
    sqlx::query("UPDATE messages SET status = $1 WHERE tenant_id = $2 AND server_id = 'm3'")
        .bind(DELETED)
        .bind(TENANT)
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(unread_of(&pool, &repo, &group, "bob").await, (2, 2));

    // Bob reads up to m3: of m1, m2 (recalled), m3 (deleted), only m1 was unread.
    repo.mark_as_read(&user("bob"), &group, 3).await.unwrap();
    assert_eq!(unread_of(&pool, &repo, &group, "bob").await, (1, 1));
    // Carol's list recount and stored count agree (m1 and m4).
    assert_eq!(unread_of(&pool, &repo, &group, "carol").await, (2, 2));

    // A message that is already recalled when it arrives adds nothing.
    message(&pool, &group, "m5", 5, "alice", RECALLED).await;
    repo.apply_message_event(&system, &group, "alice", 5, RECALLED)
        .await
        .unwrap();
    assert_eq!(unread_of(&pool, &repo, &group, "carol").await, (2, 2));

    // Unknown messages and the sender's own unread are left alone.
    repo.retract_message_unread(&system, &group, "ghost")
        .await
        .unwrap();
    assert_eq!(unread_of(&pool, &repo, &group, "carol").await, (2, 2));

    drop_schema(admin, pool, &schema).await;
}

/// Above the precise unread threshold nothing is materialized, so a retraction touches nothing
/// (and reads at most threshold + 1 member rows to find that out).
#[tokio::test]
#[ignore = "requires FLARE_CORE_CONVERSATION_TEST_DATABASE_URL pointing at a disposable PostgreSQL"]
pub(super) async fn a_retraction_in_a_large_group_touches_no_member() {
    let url = std::env::var(ENV_DATABASE_URL)
        .unwrap_or_else(|_| panic!("set {ENV_DATABASE_URL} to a disposable PostgreSQL instance"));
    let (admin, pool, schema) = isolated_schema(&url).await;
    let group = generate_group_conversation_id("unread-large");
    conversation(&pool, &group, 2).await;
    for user in ["alice", "bob", "carol"] {
        member(&pool, &group, user, 0, false, false).await;
    }
    message(&pool, &group, "m1", 1, "alice", RECALLED).await;
    sqlx::query(
        "UPDATE conversation_participants SET unread_count = 7 \
         WHERE tenant_id = $1 AND conversation_id = $2",
    )
    .bind(TENANT)
    .bind(&group)
    .execute(&pool)
    .await
    .unwrap();
    let mut config = (*test_config()).clone();
    config.large_conversation_precise_unread_threshold = 2;
    let repo = PostgresConversationRepository::new(Arc::new(pool.clone()), Arc::new(config));
    let system = Context::with_request_id("req-unread").with_tenant_id(TENANT);
    repo.retract_message_unread(&system, &group, "m1")
        .await
        .unwrap();
    let unread: Vec<i32> = sqlx::query_scalar(
        "SELECT unread_count FROM conversation_participants \
         WHERE tenant_id = $1 AND conversation_id = $2 ORDER BY user_id",
    )
    .bind(TENANT)
    .bind(&group)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(unread, [7, 7, 7]);

    drop_schema(admin, pool, &schema).await;
}
