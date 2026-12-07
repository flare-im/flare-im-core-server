//! 最近未读会话与引导页未读一致。

use super::*;

/// A live message at an explicit time (the shared `message` helper stamps "now").
pub(super) async fn message_at(
    pool: &PgPool,
    cid: &str,
    id: &str,
    seq: i64,
    sender: &str,
    at_ms: i64,
) {
    sqlx::query(
        "INSERT INTO messages (app_id, server_id, conversation_id, sender_id, seq, status, \
         timestamp, created_at) VALUES ($1, $2, $3, $4, $5, 1, to_timestamp($6::double precision / 1000), \
         to_timestamp($6::double precision / 1000))",
    )
    .bind(APP)
    .bind(id)
    .bind(cid)
    .bind(sender)
    .bind(seq)
    .bind(at_ms)
    .execute(pool)
    .await
    .unwrap();
}

pub(super) async fn recent_unread(
    handler: &ConversationGrpcHandler<Adapters>,
    caller: &Context,
    user_id: &str,
    since: i64,
    limit: i32,
) -> Result<Vec<flare_im_core_protocol_grpc::conversation::RecentUnreadConversation>, tonic::Status>
{
    use flare_im_core_protocol_grpc::conversation::ListRecentUnreadConversationsRequest;
    use flare_im_core_protocol_grpc::conversation::conversation_internal_read_service_server::ConversationInternalReadService;
    let mut request = tonic::Request::new(ListRecentUnreadConversationsRequest {
        user_id: user_id.into(),
        since,
        limit,
    });
    flare_im_server_runtime::client::set_context_metadata(&mut request, caller);
    handler
        .list_recent_unread_conversations(request)
        .await
        .map(|response| response.into_inner().conversations)
}

/// 服务身份按用户读「有新未读消息的会话」：只回答在席的会话，最后一条未撤回消息须晚于 since、
/// 不是本人发的，且本人仍有未读；从新到旧，条数封顶；应用取自上下文。
#[tokio::test]
#[ignore = "requires FLARE_CORE_CONVERSATION_TEST_DATABASE_URL pointing at a disposable PostgreSQL"]
pub(super) async fn recent_unread_conversations_follow_the_conversation_list_unread() {
    const SINCE: i64 = 1_760_000_000_000;
    let url = std::env::var(ENV_DATABASE_URL)
        .unwrap_or_else(|_| panic!("set {ENV_DATABASE_URL} to a disposable PostgreSQL instance"));
    let (admin, pool, schema) = isolated_schema(&url).await;

    // (会话, alice 的参与方式, 消息们) —— 每个会话里 bob 是对端。
    let fresh = generate_group_conversation_id("recent-fresh");
    let newer = generate_group_conversation_id("recent-newer");
    let stale = generate_group_conversation_id("recent-stale");
    let own = generate_group_conversation_id("recent-own");
    let read = generate_group_conversation_id("recent-read");
    let hidden = generate_group_conversation_id("recent-hidden");
    let left = generate_group_conversation_id("recent-left");
    let recalled = generate_group_conversation_id("recent-recalled");
    let floor = generate_group_conversation_id("recent-floor");
    for (cid, alice_hidden, alice_quit) in [
        (&fresh, false, false),
        (&newer, false, false),
        (&stale, false, false),
        (&own, false, false),
        (&read, false, false),
        (&hidden, true, false),
        (&left, false, true),
        (&recalled, false, false),
        (&floor, false, false),
    ] {
        conversation(&pool, cid, 2).await;
        member(&pool, cid, "alice", 0, alice_hidden, alice_quit).await;
        member(&pool, cid, "bob", 0, false, false).await;
    }

    // 窗口内有别人发的新消息，alice 没读：命中。fresh 另有一条窗口前的未读，未读数是 2。
    message_at(&pool, &fresh, "fresh-1", 1, "bob", SINCE - 60_000).await;
    message_at(&pool, &fresh, "fresh-2", 2, "bob", SINCE + 1_000).await;
    message_at(&pool, &newer, "newer-1", 1, "bob", SINCE + 5_000).await;
    // 最后一条在窗口之前：不算新消息，哪怕还没读。
    message_at(&pool, &stale, "stale-1", 1, "bob", SINCE - 1).await;
    // 最后一条是 alice 自己（从别的设备）发的。
    message_at(&pool, &own, "own-1", 1, "bob", SINCE + 1_000).await;
    message_at(&pool, &own, "own-2", 2, "alice", SINCE + 2_000).await;
    // alice 已经读到了最后一条（别的设备上读的）。
    message_at(&pool, &read, "read-1", 1, "bob", SINCE + 1_000).await;
    sqlx::query(
        "UPDATE conversation_participants SET last_read_seq = 1 \
         WHERE conversation_id = $1 AND user_id = 'alice'",
    )
    .bind(&read)
    .execute(&pool)
    .await
    .unwrap();
    // 隐藏了会话、已经退出：不在席。
    message_at(&pool, &hidden, "hidden-1", 1, "bob", SINCE + 1_000).await;
    message_at(&pool, &left, "left-1", 1, "bob", SINCE + 1_000).await;
    // 窗口内唯一的新消息被撤回了：没有值得提示的新消息。
    message_at(&pool, &recalled, "recalled-1", 1, "bob", SINCE - 60_000).await;
    message(
        &pool,
        &recalled,
        "recalled-2",
        2,
        "bob",
        flare_im_core_protocol_grpc_types::common::MessageStatus::Recalled as i32,
    )
    .await;
    // 新消息在 alice 的历史下限之下（她看不到）。
    message_at(&pool, &floor, "floor-1", 1, "bob", SINCE + 1_000).await;
    sqlx::query(
        "UPDATE conversation_participants SET visible_from_seq = 1 \
         WHERE conversation_id = $1 AND user_id = 'alice'",
    )
    .bind(&floor)
    .execute(&pool)
    .await
    .unwrap();
    // 另一个应用里同一个用户标识、同一个会话标识，不能串进来。
    sqlx::query(
        "INSERT INTO conversations (app_id, conversation_id, conversation_type, display_name, \
         lifecycle_state) VALUES ('app-b', $1, 2, $1, 'active')",
    )
    .bind(&fresh)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO conversation_participants (app_id, conversation_id, user_id) \
         VALUES ('app-b', $1, 'alice')",
    )
    .bind(&fresh)
    .execute(&pool)
    .await
    .unwrap();

    let repo = Arc::new(PostgresConversationRepository::new(
        Arc::new(pool.clone()),
        test_settings(),
    ));
    let handler = handler(repo);
    let push_server = Context::with_request_id("req-recent-unread")
        .with_app_id(APP)
        .with_actor(ActorContext::new("flare-push-server").with_type(ActorType::Service));

    let found = recent_unread(&handler, &push_server, "alice", SINCE, 0)
        .await
        .unwrap();
    assert_eq!(
        found
            .iter()
            .map(|c| c.conversation_id.as_str())
            .collect::<Vec<_>>(),
        [newer.as_str(), fresh.as_str()],
        "newest first; stale, own, read, hidden, left, recalled and below-the-floor are left out"
    );
    assert_eq!(found[0].last_message_id, "newer-1");
    assert_eq!(found[0].last_message_seq, 1);
    assert_eq!(found[0].last_sender_id, "bob");
    assert_eq!(found[0].last_message_time, SINCE + 5_000);
    assert_eq!(found[0].unread_count, 1);
    assert_eq!(found[1].last_message_id, "fresh-2");
    assert_eq!(found[1].last_message_seq, 2);
    assert_eq!(
        found[1].unread_count, 2,
        "the unread count is the list's, not only what arrived in the window"
    );

    // 条数封顶，窗口下界是严格的「晚于」。
    let capped = recent_unread(&handler, &push_server, "alice", SINCE, 1)
        .await
        .unwrap();
    assert_eq!(capped.len(), 1);
    assert_eq!(capped[0].conversation_id, newer);
    assert!(
        recent_unread(&handler, &push_server, "alice", SINCE + 5_000, 0)
            .await
            .unwrap()
            .is_empty()
    );
    // 从没参与任何会话的人、另一个应用里的同名用户：没有结果。
    assert!(
        recent_unread(&handler, &push_server, "nobody", SINCE, 0)
            .await
            .unwrap()
            .is_empty()
    );
    let other_app = Context::with_request_id("req-recent-unread")
        .with_app_id("app-b")
        .with_actor(ActorContext::new("flare-push-server").with_type(ActorType::Service));
    assert!(
        recent_unread(&handler, &other_app, "alice", SINCE, 0)
            .await
            .unwrap()
            .is_empty()
    );

    // 与会话列表摘要同一个未读：alice 自己的列表里，命中的两个会话未读数相同。
    let list = repo_bootstrap_unread(&pool, "alice").await;
    for conversation in &found {
        assert_eq!(
            list.get(&conversation.conversation_id).copied(),
            Some(conversation.unread_count as i32),
            "{}",
            conversation.conversation_id
        );
    }

    // 只有服务身份能按用户读：用户（哪怕读自己）被拒，空用户是参数错误。
    assert_eq!(
        recent_unread(&handler, &user("alice"), "alice", SINCE, 0)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
    assert_eq!(
        recent_unread(&handler, &push_server, " ", SINCE, 0)
            .await
            .unwrap_err()
            .code(),
        tonic::Code::InvalidArgument
    );

    drop(handler);
    drop_schema(admin, pool, &schema).await;
}

/// Unread counts of `user`'s own conversation list, by conversation.
pub(super) async fn repo_bootstrap_unread(
    pool: &PgPool,
    user_id: &str,
) -> std::collections::HashMap<String, i32> {
    let repo = PostgresConversationRepository::new(Arc::new(pool.clone()), test_settings());
    repo.load_bootstrap(&user(user_id), &Default::default(), 0)
        .await
        .unwrap()
        .summaries
        .into_iter()
        .map(|summary| (summary.conversation_id, summary.unread_count))
        .collect()
}
