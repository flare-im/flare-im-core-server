//! 成员列表与详情：隐藏会话的成员保留，离开的成员剔除；隐藏不等于已读。

use super::*;

/// One page of the participant list as `ctx`, with the member scope (`ext["members"]`) or the
/// in-seat default the delivery reads use.
pub(super) async fn list_page(
    handler: &ConversationGrpcHandler<Adapters>,
    ctx: &Context,
    cid: &str,
    members: bool,
) -> Result<(Vec<String>, i32), tonic::Status> {
    use flare_im_core_protocol_grpc::conversation::conversation_read_service_server::ConversationReadService;
    let mut ext: std::collections::HashMap<String, String> = Default::default();
    if members {
        ext.insert("members".into(), "1".into());
    }
    let mut request = tonic::Request::new(
        flare_im_core_protocol_grpc::conversation::ListConversationParticipantsRequest {
            conversation_id: cid.into(),
            limit: 50,
            ext,
            ..Default::default()
        },
    );
    flare_im_server_runtime::client::set_context_metadata(&mut request, ctx);
    handler
        .list_conversation_participants(request)
        .await
        .map(|response| {
            let page = response.into_inner();
            (
                page.participants.into_iter().map(|p| p.user_id).collect(),
                page.member_count,
            )
        })
}

pub(super) async fn detail(
    handler: &ConversationGrpcHandler<Adapters>,
    caller: &str,
    cid: &str,
) -> Result<flare_im_core_protocol::common::ConversationDetail, tonic::Status> {
    use flare_im_core_protocol_grpc::conversation::conversation_read_service_server::ConversationReadService;
    let mut request = tonic::Request::new(
        flare_im_core_protocol_grpc::conversation::GetConversationDetailRequest {
            conversation_id: cid.into(),
        },
    );
    flare_im_server_runtime::client::set_context_metadata(&mut request, &user(caller));
    handler
        .get_conversation_detail(request)
        .await
        .map(|response| response.into_inner().detail.expect("detail"))
}

/// Hiding a group only takes it off one's own list: the member list (`members` scope), the
/// detail's member count and members, and the list summary's member count keep the member who
/// hid it, and that member may read them; who left is in none of them and may read none. The
/// in-seat default (message fanout, subscriptions, offline push) still leaves the hidden member
/// out.
#[tokio::test]
#[ignore = "requires FLARE_CORE_CONVERSATION_TEST_DATABASE_URL pointing at a disposable PostgreSQL"]
pub(super) async fn member_lists_and_details_keep_who_hid_the_group_and_drop_who_left() {
    let url = std::env::var(ENV_DATABASE_URL)
        .unwrap_or_else(|_| panic!("set {ENV_DATABASE_URL} to a disposable PostgreSQL instance"));
    let (admin, pool, schema) = isolated_schema(&url).await;
    let group = generate_group_conversation_id("roster-g1");
    conversation(&pool, &group, 2).await;
    for user in ["alice", "bob", "erin"] {
        member(&pool, &group, user, 0, false, false).await;
    }
    member(&pool, &group, "frank", 0, false, true).await;
    let repo = Arc::new(PostgresConversationRepository::new(
        Arc::new(pool.clone()),
        test_settings(),
    ));
    repo.delete_conversation(&user("erin"), &group, false)
        .await
        .unwrap();
    let handler = handler(repo.clone());

    // The member list: Erin is in it and may read it; Frank is in neither.
    for caller in ["alice", "erin"] {
        let (ids, count) = list_page(&handler, &user(caller), &group, true)
            .await
            .unwrap();
        assert_eq!(ids, ["alice", "bob", "erin"], "{caller}");
        assert_eq!(count, 3, "{caller}");
    }
    let error = list_page(&handler, &user("frank"), &group, true)
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::NotFound);
    // The in-seat default the delivery reads use is unchanged: a service's fanout read and one
    // made with Erin's own forwarded identity (her read receipt's recipients) both leave her out,
    // and her identity is still accepted for the read.
    for ctx in [orchestrator(), user("erin")] {
        assert_eq!(
            list_page(&handler, &ctx, &group, false).await.unwrap().0,
            ["alice", "bob"]
        );
    }
    let error = list_page(&handler, &user("frank"), &group, false)
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::NotFound);

    // The detail: member count and caller check by the member rule.
    for caller in ["alice", "erin"] {
        assert_eq!(
            detail(&handler, caller, &group).await.unwrap().member_count,
            3
        );
    }
    let error = detail(&handler, "frank", &group).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::NotFound);

    // The list summary's member count and preview, as Alice's conversation list shows them.
    let summary = repo
        .load_bootstrap(&user("alice"), &Default::default(), 0)
        .await
        .unwrap()
        .summaries
        .into_iter()
        .find(|summary| summary.conversation_id == group)
        .expect("listed");
    assert_eq!(
        summary.metadata.get("member_count").map(String::as_str),
        Some("3")
    );
    assert_eq!(
        summary
            .member_preview
            .iter()
            .map(|p| p.user_id.as_str())
            .collect::<Vec<_>>(),
        ["alice", "bob", "erin"]
    );

    drop(handler);
    drop_schema(admin, pool, &schema).await;
}

/// The stored read, list and unread state of one participant: (last_read_seq, last_sync_seq,
/// unread_count, is_deleted).
pub(super) async fn row_state(pool: &PgPool, cid: &str, user: &str) -> (i64, i64, i32, bool) {
    sqlx::query_as(
        "SELECT COALESCE(last_read_seq, 0), COALESCE(last_sync_seq, 0), \
         COALESCE(unread_count, 0), COALESCE(is_deleted, false) \
         FROM conversation_participants \
         WHERE app_id = $1 AND conversation_id = $2 AND user_id = $3",
    )
    .bind(APP)
    .bind(cid)
    .bind(user)
    .fetch_one(pool)
    .await
    .unwrap()
}

/// `alice` sends `id` at `seq` and the conversation consumer counts it.
pub(super) async fn send(
    pool: &PgPool,
    repo: &PostgresConversationRepository,
    cid: &str,
    id: &str,
    seq: i64,
) {
    let system = Context::with_request_id("req-send").with_app_id(APP);
    message(pool, cid, id, seq, "alice", SENT).await;
    repo.apply_message_event(&system, cid, id, "alice", seq, SENT)
        .await
        .unwrap();
}

/// Hiding a conversation (what removing a contact or blocking someone does to the side that does
/// it) is not reading it. The peer's view of their own messages does not move: a single chat's
/// `peer_read_seq` and a group's read summaries and readers stay what the hider's read receipts
/// made them. The hider's own unread is cleared, stays cleared when the chat comes back to their
/// list, and only what arrives afterwards counts.
#[tokio::test]
#[ignore = "requires FLARE_CORE_CONVERSATION_TEST_DATABASE_URL pointing at a disposable PostgreSQL"]
pub(super) async fn hiding_a_conversation_is_not_reading_it() {
    let url = std::env::var(ENV_DATABASE_URL)
        .unwrap_or_else(|_| panic!("set {ENV_DATABASE_URL} to a disposable PostgreSQL instance"));
    let (admin, pool, schema) = isolated_schema(&url).await;
    let repo = Arc::new(PostgresConversationRepository::new(
        Arc::new(pool.clone()),
        test_settings(),
    ));

    // A single chat: Alice sends five messages, Bob reads two of them.
    let single = generate_single_chat_conversation_id("alice", "bob");
    conversation(&pool, &single, 1).await;
    member(&pool, &single, "alice", 0, false, false).await;
    member(&pool, &single, "bob", 0, false, false).await;
    for seq in 1..=5 {
        send(&pool, &repo, &single, &format!("s{seq}"), seq).await;
    }
    let peer_read_seq = || async {
        repo.load_bootstrap(&user("alice"), &Default::default(), 0)
            .await
            .unwrap()
            .summaries
            .into_iter()
            .find(|summary| summary.conversation_id == single)
            .and_then(|summary| summary.metadata.get("peer_read_seq").cloned())
            .expect("listed with peer_read_seq")
    };
    repo.mark_as_read(&user("bob"), &single, 2).await.unwrap();
    assert_eq!(peer_read_seq().await, "2");
    assert_eq!(row_state(&pool, &single, "bob").await, (2, 0, 3, false));

    // Bob removes Alice as a contact (or blocks her): his side of the chat is hidden.
    repo.delete_conversation(&user("bob"), &single, false)
        .await
        .unwrap();
    // Alice still sees s1 and s2 read and s3..s5 not: nothing tells her what Bob did.
    assert_eq!(peer_read_seq().await, "2");
    // Bob's read position is untouched; his unread is cleared up to the tail (5).
    assert_eq!(row_state(&pool, &single, "bob").await, (2, 5, 0, true));
    let bobs_list = repo
        .load_bootstrap(&user("bob"), &Default::default(), 0)
        .await
        .unwrap();
    assert!(
        bobs_list
            .summaries
            .iter()
            .all(|summary| summary.conversation_id != single),
        "hidden from his list"
    );

    // The chat comes back to Bob's list: what he cleared does not count as unread again, and his
    // own list shows it as read up to where he cleared it.
    let system = Context::with_request_id("req-readd").with_app_id(APP);
    repo.manage_participants(
        &system,
        &single,
        &[crate::domain::ConversationParticipant {
            user_id: "bob".into(),
            roles: vec![],
            muted: false,
            pinned: false,
            attributes: Default::default(),
            visible_from_seq: 0,
            mention_only: false,
            archived: false,
        }],
        &[],
        &[],
    )
    .await
    .unwrap();
    assert_eq!(unread_of(&pool, &repo, &single, "bob").await, (0, 0));
    let own = repo
        .load_bootstrap(&user("bob"), &Default::default(), 0)
        .await
        .unwrap()
        .summaries
        .into_iter()
        .find(|summary| summary.conversation_id == single)
        .expect("back on his list");
    assert_eq!(own.last_read_seq, 5);
    // A cleared message delivered again does not count either.
    repo.apply_message_event(&system, &single, "s4", "alice", 4, SENT)
        .await
        .unwrap();
    assert_eq!(unread_of(&pool, &repo, &single, "bob").await, (0, 0));
    // New messages count, and only they: recalling one takes it off, reading up to another takes
    // off what was counted up to it, never the cleared ones.
    for seq in 6..=8 {
        send(&pool, &repo, &single, &format!("s{seq}"), seq).await;
    }
    assert_eq!(unread_of(&pool, &repo, &single, "bob").await, (3, 3));
    sqlx::query("UPDATE messages SET status = $1 WHERE app_id = $2 AND server_id = 's6'")
        .bind(RECALLED)
        .bind(APP)
        .execute(&pool)
        .await
        .unwrap();
    repo.retract_message_unread(&system, &single, "s6")
        .await
        .unwrap();
    assert_eq!(unread_of(&pool, &repo, &single, "bob").await, (2, 2));
    repo.mark_as_read(&user("bob"), &single, 7).await.unwrap();
    assert_eq!(unread_of(&pool, &repo, &single, "bob").await, (1, 1));
    assert_eq!(peer_read_seq().await, "7");

    // A group: Carol has read the first of Alice's three messages, then removes the group from
    // her list. Alice's read summaries and readers do not change.
    let group = generate_group_conversation_id("hide-g1");
    conversation(&pool, &group, 2).await;
    for who in ["alice", "bob", "carol"] {
        member(&pool, &group, who, 0, false, false).await;
    }
    for seq in 1..=3 {
        send(&pool, &repo, &group, &format!("g{seq}"), seq).await;
    }
    repo.mark_as_read(&user("carol"), &group, 1).await.unwrap();
    let handler = handler(repo.clone());
    let all = ids(&["g1", "g2", "g3"]);
    let before = summaries(&handler, "alice", &group, all.clone())
        .await
        .unwrap()
        .summaries;
    assert_eq!(
        before,
        [
            summary("g1", 1, 1),
            summary("g2", 0, 2),
            summary("g3", 0, 2)
        ]
    );
    repo.delete_conversation(&user("carol"), &group, false)
        .await
        .unwrap();
    assert_eq!(
        summaries(&handler, "alice", &group, all)
            .await
            .unwrap()
            .summaries,
        before
    );
    let unread = readers(
        &handler,
        "alice",
        &group,
        "g2",
        MessageReaderState::Unread,
        "",
        0,
    )
    .await
    .unwrap();
    assert_eq!(unread.user_ids, ["bob", "carol"]);
    assert_eq!(row_state(&pool, &group, "carol").await, (1, 3, 0, true));

    drop(handler);
    drop_schema(admin, pool, &schema).await;
}
