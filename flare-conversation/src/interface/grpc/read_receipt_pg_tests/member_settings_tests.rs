//! 归档、成员个人设置与个人历史截断。

use super::*;

#[tokio::test]
#[ignore = "requires FLARE_CORE_CONVERSATION_TEST_DATABASE_URL pointing at a disposable PostgreSQL"]
pub(super) async fn lifecycle_archive_converges_through_incremental_bootstrap_and_keeps_history() {
    use crate::domain::{
        ConversationLifecycleState, ConversationUpdate, UpdateConversationUserSettingsPatch,
    };

    let url = std::env::var(ENV_DATABASE_URL)
        .unwrap_or_else(|_| panic!("set {ENV_DATABASE_URL} to a disposable PostgreSQL instance"));
    let (admin, pool, schema) = isolated_schema(&url).await;
    let group = generate_group_conversation_id("archive-live");
    let suspended = generate_group_conversation_id("archive-suspended");
    let alice = user("alice");
    let bob = user("bob");
    for id in [&group, &suspended] {
        conversation(&pool, id, 2).await;
        member(&pool, id, "alice", 0, false, false).await;
    }
    member(&pool, &group, "bob", 0, false, false).await;
    message(&pool, &group, "historic-message", 1, "alice", 1).await;
    sqlx::query(
        "UPDATE conversations SET lifecycle_state = 'suspended' WHERE conversation_id = $1",
    )
    .bind(&suspended)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::raw_sql("UPDATE conversations SET updated_at = '2020-01-01'; UPDATE conversation_participants SET updated_at = '2020-01-01', joined_at = '2020-01-01'; UPDATE messages SET timestamp = '2020-01-01';")
        .execute(&pool).await.unwrap();

    let repo = PostgresConversationRepository::new(Arc::new(pool.clone()), test_settings());
    let cursor = std::collections::HashMap::new();
    let original = repo.load_bootstrap(&alice, &cursor, 0).await.unwrap();
    assert_eq!(original.summaries.len(), 2);
    assert!(
        original
            .summaries
            .iter()
            .all(|summary| !summary.is_archived)
    );
    let since = original.summaries[0].server_cursor_ts.unwrap();
    let settings = |archived: bool| UpdateConversationUserSettingsPatch {
        conversation_id: group.clone(),
        is_archived: Some(archived),
        is_mention_only: None,
        is_pinned: None,
        is_muted: None,
        draft: None,
        base_settings_version: 0,
        clear_history_through_seq: None,
        notify_all: None,
    };
    assert!(
        repo.update_user_settings(&bob, &settings(true))
            .await
            .unwrap()
            .is_archived
    );

    let archive = ConversationUpdate {
        lifecycle_state: Some(ConversationLifecycleState::Archived),
        ..Default::default()
    };
    repo.update_conversation(&alice, &group, &archive)
        .await
        .unwrap();
    // Replay and a display-name update must neither resurrect the group nor bump settings twice.
    repo.update_conversation(&alice, &group, &archive)
        .await
        .unwrap();
    repo.update_conversation(
        &alice,
        &group,
        &ConversationUpdate {
            display_name: Some("Renamed archived group".into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let delta = repo.load_bootstrap(&alice, &cursor, since).await.unwrap();
    assert_eq!(delta.summaries.len(), 1);
    assert!(
        delta
            .summaries
            .iter()
            .all(|summary| summary.is_archived && summary.settings_version == 1)
    );
    let summary = delta
        .summaries
        .iter()
        .find(|summary| summary.conversation_id == group)
        .unwrap();
    assert_eq!(
        summary.display_name.as_deref(),
        Some("Renamed archived group")
    );
    assert_eq!(summary.last_message_id.as_deref(), Some("historic-message"));
    assert_eq!(
        repo.get_conversation(&alice, &suspended)
            .await
            .unwrap()
            .unwrap()
            .lifecycle_state,
        ConversationLifecycleState::Suspended
    );
    let ack = repo
        .update_user_settings(&alice, &settings(false))
        .await
        .unwrap();
    assert!(ack.is_archived);
    assert_eq!(ack.settings_version, 2);

    repo.update_conversation(
        &alice,
        &group,
        &ConversationUpdate {
            lifecycle_state: Some(ConversationLifecycleState::Active),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let alice_summary = repo
        .load_bootstrap(&alice, &cursor, 0)
        .await
        .unwrap()
        .summaries
        .into_iter()
        .find(|s| s.conversation_id == group)
        .unwrap();
    assert!(!alice_summary.is_archived);
    assert_eq!(alice_summary.settings_version, 3);
    let bob_summary = repo
        .load_bootstrap(&bob, &cursor, 0)
        .await
        .unwrap()
        .summaries
        .pop()
        .unwrap();
    assert!(bob_summary.is_archived);
    assert_eq!(bob_summary.settings_version, 3);
    drop(repo);
    drop_schema(admin, pool, &schema).await;
}

/// Muting, pinning, "only mentions" and archiving are a member's own list settings. Member lists,
/// member lookups, the member management answer and the list summary's member preview carry them
/// only on the caller's own row; a service reading the member list gets none. The in-seat delivery
/// read and a service's lookup by id without the members key (offline push decides by them) still
/// have every member's.
#[tokio::test]
#[ignore = "requires FLARE_CORE_CONVERSATION_TEST_DATABASE_URL pointing at a disposable PostgreSQL"]
pub(super) async fn member_rows_carry_personal_settings_only_for_their_owner() {
    use flare_im_core_protocol_grpc::conversation::conversation_manage_service_server::ConversationManageService;
    use flare_im_core_protocol_grpc::conversation::conversation_read_service_server::ConversationReadService;
    let url = std::env::var(ENV_DATABASE_URL)
        .unwrap_or_else(|_| panic!("set {ENV_DATABASE_URL} to a disposable PostgreSQL instance"));
    let (admin, pool, schema) = isolated_schema(&url).await;
    let group = generate_group_conversation_id("settings-g1");
    conversation(&pool, &group, 2).await;
    for who in ["alice", "bob", "carol"] {
        member(&pool, &group, who, 0, false, false).await;
    }
    let repo = Arc::new(PostgresConversationRepository::new(
        Arc::new(pool.clone()),
        test_settings(),
    ));
    let set = |muted: bool, pinned: bool, mention_only: bool, archived: bool| {
        crate::domain::UpdateConversationUserSettingsPatch {
            conversation_id: group.clone(),
            is_mention_only: Some(mention_only),
            is_pinned: Some(pinned),
            is_muted: Some(muted),
            is_archived: Some(archived),
            draft: None,
            base_settings_version: 0,
            clear_history_through_seq: None,
            notify_all: None,
        }
    };
    repo.update_user_settings(&user("bob"), &set(true, true, true, true))
        .await
        .unwrap();
    repo.update_user_settings(&user("alice"), &set(true, false, false, false))
        .await
        .unwrap();
    let handler = handler(repo.clone());
    type Row = (String, bool, bool, bool, bool);
    let rows =
        |participants: Vec<flare_im_core_protocol::common::ConversationParticipant>| -> Vec<Row> {
            let mut rows: Vec<Row> = participants
                .into_iter()
                .map(|p| (p.user_id, p.muted, p.pinned, p.mention_only, p.archived))
                .collect();
            rows.sort();
            rows
        };
    let row = |user: &str, muted: bool, pinned: bool, mention_only: bool, archived: bool| -> Row {
        (user.to_string(), muted, pinned, mention_only, archived)
    };
    let page = |ctx: Context, members: bool| {
        let handler = &handler;
        let group = group.clone();
        async move {
            let mut ext: std::collections::HashMap<String, String> = Default::default();
            if members {
                ext.insert("members".into(), "1".into());
            }
            let mut request = tonic::Request::new(
                flare_im_core_protocol_grpc::conversation::ListConversationParticipantsRequest {
                    conversation_id: group,
                    limit: 50,
                    ext,
                    ..Default::default()
                },
            );
            flare_im_server_runtime::client::set_context_metadata(&mut request, &ctx);
            handler
                .list_conversation_participants(request)
                .await
                .unwrap()
                .into_inner()
                .participants
        }
    };

    // The member list, as each member sees it: only their own row has their settings.
    assert_eq!(
        rows(page(user("alice"), true).await),
        [
            row("alice", true, false, false, false),
            row("bob", false, false, false, false),
            row("carol", false, false, false, false)
        ]
    );
    assert_eq!(
        rows(page(user("bob"), true).await),
        [
            row("alice", false, false, false, false),
            row("bob", true, true, true, true),
            row("carol", false, false, false, false)
        ]
    );
    // A service reading the member list (resource bridge, open platform) gets nobody's.
    assert!(rows(page(orchestrator(), true).await).iter().all(
        |(_, muted, pinned, mention_only, archived)| {
            !muted && !pinned && !mention_only && !archived
        }
    ));
    // The in-seat delivery read keeps them: offline push skips Bob by his settings.
    assert_eq!(
        rows(page(orchestrator(), false).await),
        [
            row("alice", true, false, false, false),
            row("bob", true, true, true, true),
            row("carol", false, false, false, false)
        ]
    );

    // The member lookup by id.
    let lookup = |ctx: Context, members: bool| {
        let handler = &handler;
        let group = group.clone();
        async move {
            let mut ext: std::collections::HashMap<String, String> =
                [("member_ids".to_string(), "alice,bob".to_string())].into();
            if members {
                ext.insert("members".into(), "1".into());
            }
            let mut request = tonic::Request::new(
                flare_im_core_protocol_grpc::conversation::ListConversationParticipantsRequest {
                    conversation_id: group,
                    ext,
                    ..Default::default()
                },
            );
            flare_im_server_runtime::client::set_context_metadata(&mut request, &ctx);
            handler
                .list_conversation_participants(request)
                .await
                .unwrap()
                .into_inner()
                .participants
        }
    };
    assert_eq!(
        rows(lookup(user("carol"), false).await),
        [
            row("alice", false, false, false, false),
            row("bob", false, false, false, false)
        ]
    );
    assert_eq!(
        rows(lookup(user("bob"), false).await),
        [
            row("alice", false, false, false, false),
            row("bob", true, true, true, true)
        ]
    );
    // Offline push reads its recipients' settings by id as a delivery read; a member check by a
    // service (the plugin resource bridge sends the members key) reads nobody's.
    assert_eq!(
        rows(lookup(orchestrator(), false).await),
        [
            row("alice", true, false, false, false),
            row("bob", true, true, true, true)
        ]
    );
    assert!(rows(lookup(orchestrator(), true).await).iter().all(
        |(_, muted, pinned, mention_only, archived)| {
            !muted && !pinned && !mention_only && !archived
        }
    ));

    // The list summary's member preview, in Alice's conversation list.
    let bootstrap = ConversationQueryHandler::<
        _,
        _,
        crate::infrastructure::adapters::storage_reader_grpc::StorageReaderClient,
    >::new(
        repo.clone(),
        Arc::new(EmptyPresence),
        None,
        ConversationDomainConfig::default(),
    );
    // Alice also turns on "all messages" for this group; each summary carries the caller's own
    // mention-only and notify-all flags.
    repo.update_user_settings(
        &user("alice"),
        &crate::domain::UpdateConversationUserSettingsPatch {
            notify_all: Some(true),
            ..set(true, false, false, false)
        },
    )
    .await
    .unwrap();
    let own_flags = |who: &'static str| {
        let bootstrap = &bootstrap;
        let group = group.clone();
        async move {
            let summary = bootstrap
                .bootstrap_conversation(&user(who), Default::default(), false, None, 0, 0)
                .await
                .unwrap()
                .summaries
                .into_iter()
                .find(|summary| summary.conversation_id == group)
                .expect("listed");
            (summary.is_mention_only, summary.notify_all)
        }
    };
    assert_eq!(own_flags("alice").await, (false, true));
    assert_eq!(own_flags("bob").await, (true, false));
    assert_eq!(own_flags("carol").await, (false, false));
    let mut preview: Vec<Row> = bootstrap
        .bootstrap_conversation(&user("alice"), Default::default(), false, None, 0, 0)
        .await
        .unwrap()
        .summaries
        .into_iter()
        .find(|summary| summary.conversation_id == group)
        .expect("listed")
        .member_preview
        .into_iter()
        .map(|member| {
            (
                member.user_id,
                member.muted,
                member.pinned,
                member.mention_only,
                member.archived,
            )
        })
        .collect();
    preview.sort();
    assert_eq!(
        preview,
        [
            row("alice", true, false, false, false),
            row("bob", false, false, false, false),
            row("carol", false, false, false, false)
        ]
    );

    // The member management answer, to the member who added Dave.
    let mut request = tonic::Request::new(
        flare_im_core_protocol_grpc::conversation::ManageParticipantsRequest {
            conversation_id: group.clone(),
            to_add: vec![flare_im_core_protocol::common::ConversationParticipant {
                user_id: "dave".into(),
                ..Default::default()
            }],
            ..Default::default()
        },
    );
    flare_im_server_runtime::client::set_context_metadata(&mut request, &user("carol"));
    let answer = handler
        .manage_participants(request)
        .await
        .unwrap()
        .into_inner()
        .participants;
    assert!(
        rows(answer)
            .iter()
            .all(|(_, muted, pinned, mention_only, archived)| {
                !muted && !pinned && !mention_only && !archived
            })
    );
    // The stored settings themselves are untouched.
    assert_eq!(
        rows(page(orchestrator(), false).await)
            .into_iter()
            .find(|(user, ..)| user == "bob"),
        Some(row("bob", true, true, true, true))
    );

    drop(handler);
    drop_schema(admin, pool, &schema).await;
}

/// The stored membership of one participant: (roles, muted, pinned, mention_only, is_deleted,
/// attributes, settings_version).
pub(super) type StoredMember = (Vec<String>, bool, bool, bool, bool, serde_json::Value, i64);

pub(super) async fn stored_member(pool: &PgPool, cid: &str, user: &str) -> StoredMember {
    sqlx::query_as(
        "SELECT COALESCE(roles, ARRAY[]::text[]), COALESCE(muted, false), \
         COALESCE(pinned, false), mention_only, COALESCE(is_deleted, false), \
         COALESCE(attributes, '{}'::jsonb), settings_version \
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

/// Adding someone who is already a member (the add-members flow run again, the message pipeline
/// repairing the members of an existing conversation, a concurrent ensure) updates what makes them
/// a member, their roles, attributes, history floor and their place in the list, and leaves their
/// own muted, pinned and mention-only settings alone: whoever adds them does not decide those. A
/// new member still starts with what the request gives.
#[tokio::test]
#[ignore = "requires FLARE_CORE_CONVERSATION_TEST_DATABASE_URL pointing at a disposable PostgreSQL"]
pub(super) async fn adding_an_existing_member_keeps_their_own_settings() {
    let url = std::env::var(ENV_DATABASE_URL)
        .unwrap_or_else(|_| panic!("set {ENV_DATABASE_URL} to a disposable PostgreSQL instance"));
    let (admin, pool, schema) = isolated_schema(&url).await;
    let group = generate_group_conversation_id("readd-g1");
    conversation(&pool, &group, 2).await;
    for who in ["alice", "bob"] {
        member(&pool, &group, who, 0, false, false).await;
    }
    let repo = PostgresConversationRepository::new(Arc::new(pool.clone()), test_settings());
    repo.update_user_settings(
        &user("bob"),
        &crate::domain::UpdateConversationUserSettingsPatch {
            conversation_id: group.clone(),
            is_mention_only: Some(true),
            is_pinned: Some(true),
            is_muted: Some(true),
            is_archived: None,
            draft: None,
            base_settings_version: 0,
            clear_history_through_seq: None,
            notify_all: None,
        },
    )
    .await
    .unwrap();
    // Bob also hides the group: being added again brings it back to his list.
    repo.delete_conversation(&user("bob"), &group, false)
        .await
        .unwrap();
    let (.., bobs_version) = stored_member(&pool, &group, "bob").await;
    assert!(bobs_version > 0, "the settings update bumps the version");

    let participant = |user_id: &str, roles: &[&str], muted: bool, pinned: bool| {
        crate::domain::ConversationParticipant {
            user_id: user_id.into(),
            roles: roles.iter().map(|role| role.to_string()).collect(),
            muted,
            pinned,
            attributes: [("source".to_string(), "invite".to_string())].into(),
            visible_from_seq: 0,
            mention_only: false,
            archived: false,
        }
    };
    let invite = serde_json::json!({"source": "invite"});

    // The add-members flow: Bob again with the request's defaults, Carol new and muted by it.
    repo.manage_participants(
        &orchestrator(),
        &group,
        &[
            participant("bob", &["admin"], false, false),
            participant("carol", &["member"], true, true),
        ],
        &[],
        &[],
    )
    .await
    .unwrap();
    assert_eq!(
        stored_member(&pool, &group, "bob").await,
        (
            vec!["admin".to_string()],
            true,
            true,
            true,
            false,
            invite.clone(),
            bobs_version
        )
    );
    assert_eq!(
        stored_member(&pool, &group, "carol").await,
        (
            vec!["member".to_string()],
            true,
            true,
            false,
            false,
            invite.clone(),
            0
        )
    );

    // A concurrent ensure of the same conversation writes its members through the same upsert.
    let now = chrono::Utc::now();
    repo.create_conversation(
        &orchestrator(),
        &crate::domain::Conversation {
            app_id: APP.into(),
            conversation_id: group.clone(),
            conversation_type: crate::domain::ConversationType::Group,
            business_type: String::new(),
            channel_id: String::new(),
            display_name: None,
            attributes: Default::default(),
            participants: vec![
                participant("alice", &["owner"], false, false),
                participant("bob", &["member"], false, false),
            ],
            visibility: crate::domain::ConversationVisibility::Private,
            lifecycle_state: crate::domain::ConversationLifecycleState::Active,
            policy: None,
            created_at: now,
            updated_at: now,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        stored_member(&pool, &group, "bob").await,
        (
            vec!["member".to_string()],
            true,
            true,
            true,
            false,
            invite,
            bobs_version
        )
    );

    drop_schema(admin, pool, &schema).await;
}

#[tokio::test]
#[ignore = "requires FLARE_CORE_CONVERSATION_TEST_DATABASE_URL pointing at a disposable PostgreSQL"]
pub(super) async fn personal_history_cutoff_is_monotonic_and_isolated_from_other_members() {
    let url = std::env::var(ENV_DATABASE_URL)
        .unwrap_or_else(|_| panic!("set {ENV_DATABASE_URL} to a disposable PostgreSQL instance"));
    let (admin, pool, schema) = isolated_schema(&url).await;
    let group = generate_group_conversation_id("personal-history");
    conversation(&pool, &group, 2).await;
    member(&pool, &group, "alice", 0, false, false).await;
    member(&pool, &group, "bob", 0, false, false).await;
    member(&pool, &group, "former", 0, false, true).await;
    message(&pool, &group, "old", 2, "bob", 1).await;
    let repo = PostgresConversationRepository::new(Arc::new(pool.clone()), test_settings());

    let clear = |seq| crate::domain::UpdateConversationUserSettingsPatch {
        conversation_id: group.clone(),
        clear_history_through_seq: Some(seq),
        is_mention_only: None,
        is_pinned: None,
        is_muted: None,
        is_archived: None,
        draft: None,
        base_settings_version: 0,
        notify_all: None,
    };
    let result = repo
        .update_user_settings(&user("alice"), &clear(u64::MAX))
        .await
        .unwrap();
    assert_eq!(result.history_cleared_through_seq, 2);
    let alice = repo
        .load_bootstrap(&user("alice"), &Default::default(), 0)
        .await
        .unwrap();
    let bob = repo
        .load_bootstrap(&user("bob"), &Default::default(), 0)
        .await
        .unwrap();
    assert_eq!(alice.summaries[0].visible_after_seq, 2);
    assert!(alice.summaries[0].last_message_id.is_none());
    assert_eq!(bob.summaries[0].visible_after_seq, 0);
    assert_eq!(bob.summaries[0].last_message_id.as_deref(), Some("old"));
    message(&pool, &group, "new", 3, "bob", 1).await;
    let result = repo
        .update_user_settings(&user("alice"), &clear(1))
        .await
        .unwrap();
    assert_eq!(result.history_cleared_through_seq, 2);
    assert!(
        repo.update_user_settings(&user("former"), &clear(3))
            .await
            .is_err()
    );
    let rows: Vec<(String, i64)> = sqlx::query_as(
        "SELECT user_id, history_cleared_through_seq FROM conversation_participants ORDER BY user_id",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        rows,
        vec![("alice".into(), 2), ("bob".into(), 0), ("former".into(), 0)]
    );
    drop_schema(admin, pool, &schema).await;
}
