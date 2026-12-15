//! 已读回执：按已读水位统计谁读了，成员上限约束读取代价。

use super::*;

struct ReceiptGrant(std::sync::atomic::AtomicBool);

#[async_trait::async_trait]
impl crate::domain::ports::RosterPolicy for ReceiptGrant {
    fn configured(&self) -> bool {
        true
    }

    async fn allowed_channels(
        &self,
        _: &Context,
        channels: &[(String, bool)],
        disclosure: crate::domain::ports::RosterDisclosure,
    ) -> FlareResult<std::collections::HashSet<String>> {
        let allowed = disclosure == crate::domain::ports::RosterDisclosure::Full
            || self.0.load(std::sync::atomic::Ordering::SeqCst);
        Ok(channels
            .iter()
            .filter(|_| allowed)
            .map(|(id, _)| id.clone())
            .collect())
    }
}

#[tokio::test]
#[ignore = "requires FLARE_CORE_CONVERSATION_TEST_DATABASE_URL pointing at a disposable PostgreSQL"]
async fn unread_grant_respects_history_sender_and_revocation_between_pages() {
    use crate::domain::ReaderState::{Read, Unread};
    use std::sync::atomic::{AtomicBool, Ordering};
    let url = std::env::var(ENV_DATABASE_URL).expect("disposable PostgreSQL required");
    let (admin, pool, schema) = isolated_schema(&url).await;
    let cid = generate_group_conversation_id("receipts-window");
    conversation(&pool, &cid, 2).await;
    sqlx::query(
        "UPDATE conversations SET channel_id = 'receipts-window', business_type = 'external'",
    )
    .execute(&pool)
    .await
    .unwrap();
    member(&pool, &cid, "author", 0, false, false).await;
    member(&pool, &cid, "viewer", 3, false, false).await;
    many_members(&pool, &cid, "member", 501).await;
    message(&pool, &cid, "old", 3, "author", SENT).await;
    message(&pool, &cid, "visible", 4, "author", SENT).await;
    message(&pool, &cid, "gone", 5, "author", RECALLED).await;
    let repo = Arc::new(PostgresConversationRepository::new(
        Arc::new(pool.clone()),
        test_settings(),
    ));
    let grant = Arc::new(ReceiptGrant(AtomicBool::new(true)));
    let handler = ConversationQueryHandler::<
        _,
        _,
        crate::infrastructure::adapters::storage_reader_grpc::StorageReaderClient,
    >::new(
        repo,
        Arc::new(EmptyPresence),
        None,
        ConversationDomainConfig::default(),
    )
    .with_roster_policy(grant.clone(), vec!["external".into()]);
    let ctx = user("viewer");
    for (id, side) in [
        ("old", Unread),
        ("gone", Unread),
        ("missing", Unread),
        ("visible", Read),
    ] {
        let error = handler
            .message_readers(&ctx, &cid, id, side, "", 50)
            .await
            .unwrap_err();
        assert_eq!(
            error.code(),
            Some(flare_im_server_runtime::error::ErrorCode::MessageNotFound)
        );
    }
    let page = handler
        .message_readers(&ctx, &cid, "visible", Unread, "", 200)
        .await
        .unwrap();
    assert_eq!(page.counts.unwrap().unread_count, 502);
    assert_eq!(page.user_ids.len(), 200);
    assert!(!page.user_ids.iter().any(|id| id == "author"));
    assert!(page.has_more);
    grant.0.store(false, Ordering::SeqCst);
    assert!(
        handler
            .message_readers(&ctx, &cid, "visible", Unread, &page.next_cursor, 200)
            .await
            .is_err()
    );
    drop(handler);
    drop_schema(admin, pool, &schema).await;
}

#[tokio::test]
#[ignore = "requires FLARE_CORE_CONVERSATION_TEST_DATABASE_URL pointing at a disposable PostgreSQL"]
pub(super) async fn senders_see_who_read_their_group_messages_by_read_watermark() {
    let url = std::env::var(ENV_DATABASE_URL)
        .unwrap_or_else(|_| panic!("set {ENV_DATABASE_URL} to a disposable PostgreSQL instance"));
    let (admin, pool, schema) = isolated_schema(&url).await;
    let group = generate_group_conversation_id("receipts-g1");
    let other = generate_group_conversation_id("receipts-g2");
    conversation(&pool, &group, 2).await;
    conversation(&pool, &other, 2).await;
    member(&pool, &group, "alice", 0, false, false).await;
    member(&pool, &group, "bob", 0, false, false).await;
    member(&pool, &group, "carol", 0, false, false).await;
    // Joined with history hidden up to seq 8.
    member(&pool, &group, "dave", 8, false, false).await;
    // Erin hides the conversation below (still a member); Frank left it (no longer one).
    member(&pool, &group, "erin", 0, false, false).await;
    member(&pool, &group, "frank", 0, false, true).await;
    member(&pool, &other, "alice", 0, false, false).await;
    for (id, seq, sender, status) in [
        ("m5", 5, "alice", SENT),
        ("m8", 8, "alice", SENT),
        ("mb", 9, "bob", SENT),
        ("m10", 10, "alice", SENT),
        ("mr", 11, "alice", RECALLED),
        ("m12", 12, "alice", SENT),
    ] {
        message(&pool, &group, id, seq, sender, status).await;
    }
    message(&pool, &other, "mx", 1, "alice", SENT).await;
    let repo = Arc::new(PostgresConversationRepository::new(
        Arc::new(pool.clone()),
        test_settings(),
    ));
    // Read positions through the path read receipts take.
    for (reader, seq) in [("bob", 10), ("carol", 5), ("dave", 12), ("erin", 12)] {
        repo.mark_as_read(&user(reader), &group, seq).await.unwrap();
    }
    // Hiding is the list's business: Erin stays a member, with the read position her receipts
    // gave her (12).
    repo.delete_conversation(&user("erin"), &group, false)
        .await
        .unwrap();
    let handler = handler(repo.clone());

    // Request order is kept; another member's, a recalled, another conversation's and an
    // unknown message are left out.
    let answer = summaries(
        &handler,
        "alice",
        &group,
        ids(&["m10", "mb", "m5", "ghost", "mx", "mr", "m8", "m12"]),
    )
    .await
    .unwrap();
    assert!(answer.available);
    assert_eq!(answer.conversation_id, group);
    assert_eq!(
        answer.summaries,
        [
            // bob 10, dave 12 (sees > 8), erin 12 (hid it, still a member); carol 5 has not.
            summary("m10", 3, 1),
            // bob, carol and erin; dave never sees seq 5.
            summary("m5", 3, 0),
            // dave's floor is 8: seq 8 is hidden from him.
            summary("m8", 2, 1),
            summary("m12", 2, 2),
        ]
    );
    // Bob sees only his own message: of alice (never read), carol (5), dave and erin (12), dave
    // and erin have.
    let answer = summaries(&handler, "bob", &group, ids(&["m10", "mb"]))
        .await
        .unwrap();
    assert_eq!(answer.summaries, [summary("mb", 2, 2)]);
    // Erin, who hid the conversation, still asks about her own messages (she has none here).
    let answer = summaries(&handler, "erin", &group, ids(&["m10"]))
        .await
        .unwrap();
    assert!(answer.available && answer.summaries.is_empty());

    // Readers, page by page, in user id order; both sides partition the members who see it.
    let mut read = Vec::new();
    let mut cursor = String::new();
    loop {
        let page = readers(
            &handler,
            "alice",
            &group,
            "m10",
            MessageReaderState::Read,
            &cursor,
            1,
        )
        .await
        .unwrap();
        assert!(page.available);
        assert_eq!(page.summary, Some(summary("m10", 3, 1)));
        read.extend(page.user_ids);
        if !page.has_more {
            break;
        }
        cursor = page.next_cursor;
    }
    assert_eq!(read, ["bob", "dave", "erin"]);
    let unread = readers(
        &handler,
        "alice",
        &group,
        "m10",
        MessageReaderState::Unread,
        "",
        0,
    )
    .await
    .unwrap();
    assert_eq!(unread.user_ids, ["carol"]);
    assert!(!unread.has_more);

    // Only the sender asks who read a message. Anyone else gets exactly the answer an id naming
    // nothing gets, so a member who joined later (Dave sees nothing up to seq 8) cannot tell
    // whether an id names a message from before he joined.
    let unknown = readers(
        &handler,
        "dave",
        &group,
        "ghost",
        MessageReaderState::Read,
        "",
        0,
    )
    .await
    .unwrap_err();
    assert_eq!(unknown.code(), tonic::Code::NotFound);
    for (caller, id) in [
        ("bob", "m10"),
        ("dave", "m5"),
        ("dave", "m8"),
        ("alice", "mb"),
    ] {
        let refused = readers(
            &handler,
            caller,
            &group,
            id,
            MessageReaderState::Read,
            "",
            0,
        )
        .await
        .unwrap_err();
        assert_eq!(
            (refused.code(), refused.message()),
            (unknown.code(), unknown.message()),
            "{caller} asking about {id}"
        );
    }
    // A recalled message, another conversation's and an unknown one are not found.
    for id in ["mr", "mx", "ghost"] {
        let missing = readers(
            &handler,
            "alice",
            &group,
            id,
            MessageReaderState::Read,
            "",
            0,
        )
        .await
        .unwrap_err();
        assert_eq!(missing.code(), tonic::Code::NotFound, "{id}");
    }

    // Callers who left, or never joined, are answered as for a missing conversation.
    for outsider in ["frank", "zed"] {
        let error = summaries(&handler, outsider, &group, ids(&["m10"]))
            .await
            .unwrap_err();
        assert_eq!(error.code(), tonic::Code::NotFound, "{outsider}");
        let error = readers(
            &handler,
            outsider,
            &group,
            "m10",
            MessageReaderState::Read,
            "",
            0,
        )
        .await
        .unwrap_err();
        assert_eq!(error.code(), tonic::Code::NotFound, "{outsider}");
    }

    // Malformed requests.
    for bad in [
        Vec::new(),
        ids(&["m10", "m10"]),
        ids(&["m10", " "]),
        (0..51).map(|i| format!("m{i}")).collect(),
    ] {
        let error = summaries(&handler, "alice", &group, bad).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
    }
    for (state, limit) in [
        (MessageReaderState::Unspecified, 0),
        (MessageReaderState::Read, 201),
        (MessageReaderState::Read, -1),
    ] {
        let error = readers(&handler, "alice", &group, "m10", state, "", limit)
            .await
            .unwrap_err();
        assert_eq!(
            error.code(),
            tonic::Code::InvalidArgument,
            "{state:?} {limit}"
        );
    }

    // A single chat has no group receipts (the peer's read position is the summary's
    // `peer_read_seq`).
    let single = generate_single_chat_conversation_id("alice", "bob");
    conversation(&pool, &single, 1).await;
    member(&pool, &single, "alice", 0, false, false).await;
    member(&pool, &single, "bob", 0, false, false).await;
    message(&pool, &single, "ms", 1, "alice", SENT).await;
    let answer = summaries(&handler, "alice", &single, ids(&["ms"]))
        .await
        .unwrap();
    assert!(!answer.available);
    assert!(answer.summaries.is_empty());
    let page = readers(
        &handler,
        "alice",
        &single,
        "ms",
        MessageReaderState::Read,
        "",
        0,
    )
    .await
    .unwrap();
    assert!(!page.available);
    assert!(page.summary.is_none() && page.user_ids.is_empty());

    drop(handler);
    drop_schema(admin, pool, &schema).await;
}

/// The member limit and the cost around it: a small group, exactly the limit, one past it, and a
/// 100,000-member group (which reads one row past the limit and stops). Prints the timings.
#[tokio::test]
#[ignore = "requires FLARE_CORE_CONVERSATION_TEST_DATABASE_URL pointing at a disposable PostgreSQL"]
pub(super) async fn the_member_limit_bounds_every_read_and_the_cost_stays_flat() {
    let url = std::env::var(ENV_DATABASE_URL)
        .unwrap_or_else(|_| panic!("set {ENV_DATABASE_URL} to a disposable PostgreSQL instance"));
    let (admin, pool, schema) = isolated_schema(&url).await;
    let limit = crate::domain::aggregate::read_receipt::READ_RECEIPT_MEMBER_LIMIT as i64;
    let batch = crate::domain::aggregate::read_receipt::MAX_READ_SUMMARY_MESSAGES as i64;
    let repo = Arc::new(PostgresConversationRepository::new(
        Arc::new(pool.clone()),
        test_settings(),
    ));
    let handler = handler(repo.clone());

    // (name, members besides the sender, available)
    let cases = [
        ("small", 9, true),
        ("at-limit", limit - 1, true),
        ("past-limit", limit, false),
        ("100k", 100_000, false),
    ];
    for (name, others, available) in cases {
        let cid = generate_group_conversation_id(&format!("receipts-{name}"));
        conversation(&pool, &cid, 2).await;
        member(&pool, &cid, "alice", 0, false, false).await;
        many_members(&pool, &cid, "m", others).await;
        let message_ids: Vec<String> = (1..=batch).map(|seq| format!("{name}-{seq}")).collect();
        for (seq, id) in (1..=batch).zip(&message_ids) {
            message(&pool, &cid, id, seq, "alice", SENT).await;
        }
        // Half of the members have read up to the middle of the page.
        sqlx::query(
            "UPDATE conversation_participants SET last_read_seq = $3 \
             WHERE app_id = $1 AND conversation_id = $2 AND user_id <> 'alice' \
               AND right(user_id, 1) IN ('0', '2', '4', '6', '8')",
        )
        .bind(APP)
        .bind(&cid)
        .bind(batch / 2)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query("ANALYZE conversation_participants")
            .execute(&pool)
            .await
            .unwrap();

        // Warm, then time a few calls.
        summaries(&handler, "alice", &cid, message_ids.clone())
            .await
            .unwrap();
        let runs = 5;
        let started = Instant::now();
        let mut answer = None;
        for _ in 0..runs {
            answer = Some(
                summaries(&handler, "alice", &cid, message_ids.clone())
                    .await
                    .unwrap(),
            );
        }
        let per_call = started.elapsed() / runs;
        let answer = answer.unwrap();
        println!(
            "read summaries {name}: {} members, {batch} messages, {per_call:?} per call, available={}",
            others + 1,
            answer.available
        );
        assert_eq!(answer.available, available, "{name}");
        if available {
            assert_eq!(answer.summaries.len(), batch as usize);
            let even = (1..=others).filter(|i| i % 2 == 0).count() as u32;
            let first = &answer.summaries[0];
            assert_eq!(
                (first.read_count, first.total),
                (even, others as u32),
                "{name}"
            );
            let last = answer.summaries.last().unwrap();
            assert_eq!((last.read_count, last.unread_count), (0, others as u32));
        } else {
            assert!(answer.summaries.is_empty());
        }
        // The member read never takes more than one row past the limit.
        let rows = repo
            .list_member_read_positions(&user("alice"), &cid, limit as usize + 1)
            .await
            .unwrap();
        assert_eq!(rows.len() as i64, (others + 1).min(limit + 1), "{name}");
    }

    drop(handler);
    drop_schema(admin, pool, &schema).await;
}
