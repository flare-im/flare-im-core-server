//! Plugin shared state end to end on PostgreSQL, every hop the production code except the two MQ
//! and gRPC transports: Storage Writer stores the card and binds its entity, Capability's publisher
//! checks and claims versions on the bindings, Orchestrator's `EventHandler` validates, sequences
//! and fans the event out, Storage Writer applies it (side table + `events`), Storage Reader serves
//! history (extra) and offline sync (events).
//!
//! Needs `FLARE_CORE_PLUGIN_STATE_TEST_DATABASE_URL`: a disposable database whose name starts with
//! `flare_c2_`, initialized with `initial/schema.sql`. Ignored by default (`cargo test -- --ignored`).
use crate::application::handlers::command::plugin_state::tests::{POLL_MANIFEST, poll_snapshot};
use crate::application::handlers::command::plugin_state::{
    PluginStateMetrics, PluginStatePublisher, PublishScope, PublishSource,
};
use crate::domain::write_repo::plugin_state::PluginStateEventSink;
use crate::infrastructure::adapters::plugin_state_events::{
    plugin_state_event, verified_publisher_context,
};
use crate::infrastructure::postgres_write::plugin_entity_bindings::PostgresPluginEntityBindings;
use flare_im_core_capability_core::plugin::resource::EntityStatePublishOutcome;
use flare_im_core_capability_core::plugin::runtime::{
    PluginProjection, PluginRuntimeSnapshot, ProjectedLifecycle, ProjectedPlugin,
};
use flare_im_core_capability_core::plugin::state::SharedState;
use flare_im_core_contracts::Ctx;
use flare_im_core_message_pipeline::{ConversationType, PushRepository, RecipientRepository};
use flare_im_core_protocol_grpc_types::common::{
    Event, EventType, Message, PluginStateEvent, PushEnvelope,
};
use flare_im_server_runtime::error::Result;
use flare_orchestrator::application::handlers::command::EventDomainService;
use flare_orchestrator::application::handlers::command::EventHandler;
use flare_orchestrator::domain::ports::SequenceAllocatorPort;
use flare_storage_reader::MessageStorage;
use flare_storage_reader::infrastructure::postgres_read::PgMessageStorage;
use flare_storage_reader::infrastructure::postgres_read::base::PostgresBaseStorage;
use flare_storage_writer::application::handlers::command::EventApplicationService;
use flare_storage_writer::domain::aggregate::Message as StoredMessage;
use flare_storage_writer::domain::{ArchiveStoreRepository, PluginEntityBindingRepository};
use flare_storage_writer::infrastructure::postgres_write::event_stream::PostgresEventStreamStore;
use flare_storage_writer::infrastructure::postgres_write::postgres_store::PostgresMessageStore;
use serde_json::json;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const APP: &str = "app-a";
const GROUP: &str = "2C2PLUGINSTATETEST01";
const CARD: &str = "c2-poll-card-1";
const MEMBERS: [&str; 3] = ["alice", "bob", "carol"];

type Writer = EventApplicationService<PostgresMessageStore, PostgresEventStreamStore>;

/// Orchestrator's MQ boundary: records the fan-out and hands the event to Storage Writer, as the
/// storage and push topics would.
struct Topics {
    writer: Arc<Writer>,
    fanned_out: Mutex<Vec<(Event, Vec<String>)>>,
}
impl PushRepository for Topics {
    async fn publish_message(
        &self,
        _: &Ctx,
        _: Message,
        _: Vec<String>,
        _: String,
        _: bool,
    ) -> Result<()> {
        unreachable!()
    }
    async fn publish_event(
        &self,
        ctx: &Ctx,
        event: Event,
        recipients: Vec<String>,
        _conversation_id: String,
    ) -> Result<()> {
        self.fanned_out
            .lock()
            .unwrap()
            .push((event.clone(), recipients));
        let stored = stored_plugin_state(&event, ctx);
        self.writer.process_event(ctx, &stored).await
    }
    async fn persistence_only_message(&self, _: &Ctx, _: Message, _: String) -> Result<()> {
        unreachable!()
    }
    async fn persistence_only_event(&self, _: &Ctx, _: Event, _: String) -> Result<()> {
        unreachable!()
    }
    async fn push_only_message(
        &self,
        _: &Ctx,
        _: Message,
        _: Vec<String>,
        _: String,
    ) -> Result<()> {
        unreachable!()
    }
    async fn push_only_event(&self, _: &Ctx, _: Event, _: Vec<String>, _: String) -> Result<()> {
        unreachable!()
    }
    async fn publish_push_envelope(&self, _: &Ctx, _: PushEnvelope) -> Result<()> {
        unreachable!()
    }
}

/// The card is seq 1; events follow.
struct Seq(AtomicU64);
impl SequenceAllocatorPort for Seq {
    async fn allocate_seq(&self, _: &Ctx, _: &str, _: &str) -> Result<u64> {
        Ok(self.0.fetch_add(1, Ordering::SeqCst) + 1)
    }
}

struct Members;
impl RecipientRepository for Members {
    fn get_message_recipients<'a>(
        &'a self,
        _: &'a Ctx,
        _: &'a str,
        _: ConversationType,
        _: Option<&'a str>,
        _: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<String>>> + Send + 'a>> {
        unreachable!()
    }
    fn get_event_recipients<'a>(
        &'a self,
        _: &'a Ctx,
        _: &'a str,
        _: &'a str,
        _: EventType,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<String>>> + Send + 'a>> {
        unreachable!()
    }
    fn get_conversation_members<'a>(
        &'a self,
        _: &'a Ctx,
        _: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<String>>> + Send + 'a>> {
        Box::pin(async { Ok(MEMBERS.map(String::from).to_vec()) })
    }
    fn get_conversation_member_count<'a>(
        &'a self,
        _: &'a Ctx,
        _: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<usize>> + Send + 'a>> {
        Box::pin(async { Ok(3) })
    }
}

/// Capability's internal event entry, in process instead of over gRPC: same event, same context.
struct InProcessOrchestrator(EventHandler<Topics, Seq>);
#[async_trait::async_trait]
impl PluginStateEventSink for InProcessOrchestrator {
    async fn publish(
        &self,
        app_id: &str,
        conversation_id: &str,
        event: PluginStateEvent,
    ) -> Result<()> {
        // Boxed: the orchestrator's event future is too deep to lay out inline here.
        Box::pin(self.0.handle_event(
            &verified_publisher_context(app_id),
            plugin_state_event(conversation_id, event),
        ))
        .await
    }
}

fn ctx() -> Ctx {
    Arc::new(flare_im_server_runtime::Context::with_request_id("pg-test").with_app_id(APP))
}

fn vote(version: u64, counts: [u64; 2], voters: u64) -> SharedState {
    serde_json::from_value(json!({
        "entity": "poll-1",
        "version": version,
        "values": {"counts": counts, "voterCount": voters}
    }))
    .unwrap()
}

fn card() -> StoredMessage {
    let envelope = json!({
        "pluginId": "example.poll",
        "contributionId": "example.poll.card",
        "schemaVersion": 1,
        "summary": "[Poll] Lunch?",
        "payload": {"pollId": "poll-1", "question": "Lunch?", "options": ["Noodles", "Rice"], "counts": [0, 0]}
    });
    StoredMessage {
        server_id: CARD.into(),
        conversation_id: GROUP.into(),
        client_msg_id: format!("{CARD}-client"),
        sender_id: "alice".into(),
        conversation_seq: 1,
        conversation_type: 2,
        message_type: 14,
        content: Some(flare_im_core_protocol_grpc_types::common::MessageContent {
            content: Some(
                flare_im_core_protocol_grpc_types::common::message_content::Content::AppCard(
                    flare_im_core_protocol_grpc_types::common::AppCardContent {
                        app_id: "example.poll".into(),
                        card_type: "flare.plugin.message.v1".into(),
                        payload: serde_json::to_vec(&envelope).unwrap(),
                        ..Default::default()
                    },
                ),
            ),
        }),
        status: 2,
        extra: [
            ("app_id".to_string(), APP.to_string()),
            // A sender's attempt to preset the shared layer never reaches readers.
            ("pluginSharedStateVersion".to_string(), "999".to_string()),
        ]
        .into_iter()
        .collect(),
        timestamp: Some(prost_types::Timestamp {
            seconds: chrono::Utc::now().timestamp(),
            nanos: 0,
        }),
        ..Default::default()
    }
}

/// Both tests reset and use the same app: they run one at a time.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// The control plane's part: `snapshot`'s manifest in the registry and its wire form stored.
async fn store_projection(pool: &sqlx::PgPool, snapshot: &PluginRuntimeSnapshot) {
    let plugin = &snapshot.plugins[0];
    sqlx::query(
        "INSERT INTO plugin_versions (plugin_id, plugin_version, manifest_digest, manifest_json, \
         display_name, publisher_id, key_id, signature, kind) \
         VALUES ($1, $2, $3, $4, 'test', 'test', 'test', 'test', 'im') ON CONFLICT DO NOTHING",
    )
    .bind(&plugin.grant.plugin_id)
    .bind(&plugin.grant.plugin_version)
    .bind(&plugin.grant.manifest_digest)
    .bind(POLL_MANIFEST)
    .execute(pool)
    .await
    .unwrap();
    let projection = PluginProjection {
        app_id: snapshot.app_id.clone(),
        tenant_id: snapshot.tenant_id.clone(),
        version: snapshot.version,
        issued_at_ms: snapshot.issued_at_ms,
        valid_until_ms: snapshot.valid_until_ms,
        plugins: vec![ProjectedPlugin {
            grant: plugin.grant.clone(),
            lifecycle: ProjectedLifecycle::Installed,
            export_until_ms: None,
            features: plugin.features.clone(),
            web_bundles: Vec::new(),
        }],
        bindings: Vec::new(),
    };
    sqlx::query("INSERT INTO plugin_authorization_snapshots(app_id, version, snapshot, valid_until_ms) VALUES ($1, $2, $3, $4)")
        .bind(APP)
        .bind(projection.version as i64)
        .bind(serde_json::to_value(&projection).unwrap())
        .bind(projection.valid_until_ms)
        .execute(pool)
        .await
        .unwrap();
}

async fn reset(pool: &sqlx::PgPool) {
    for table in [
        "DELETE FROM plugin_entity_lifecycle_outbox WHERE app_id = $1",
        "DELETE FROM message_plugin_states WHERE app_id = $1",
        "DELETE FROM plugin_entity_bindings WHERE app_id = $1",
        "DELETE FROM events WHERE app_id = $1",
        "DELETE FROM message_operation_history WHERE app_id = $1",
        "DELETE FROM message_write_ledger WHERE app_id = $1",
        "DELETE FROM messages WHERE app_id = $1",
        "DELETE FROM plugin_authorization_snapshots WHERE app_id = $1",
    ] {
        sqlx::query(table).bind(APP).execute(pool).await.unwrap();
    }
}

async fn wait_for(mut done: impl FnMut() -> bool) {
    for _ in 0..200 {
        if done() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("condition not reached");
}

#[tokio::test]
#[ignore = "needs FLARE_CORE_PLUGIN_STATE_TEST_DATABASE_URL (a disposable flare_c2_* database from initial/schema.sql)"]
async fn two_voters_publish_a_third_member_receives_and_offline_sync_converges() {
    let _serial = SERIAL.lock().await;
    let url = std::env::var("FLARE_CORE_PLUGIN_STATE_TEST_DATABASE_URL").expect("database url");
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    let name: String = sqlx::query_scalar("SELECT current_database()")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(name.starts_with("flare_c2_"), "refusing database {name}");
    reset(&pool).await;

    // The app enabled the example poll (control plane projection).
    let snapshot = poll_snapshot("http://127.0.0.1:1".into());
    store_projection(&pool, &snapshot).await;

    // Storage Writer stores Alice's card and binds its entity.
    let messages = Arc::new(PostgresMessageStore::from_pool(pool.clone()));
    messages.store_archive(&ctx(), &card()).await.unwrap();
    assert_eq!(
        messages
            .plugin_entity_bindings()
            .register(&ctx(), APP, &[card()])
            .await
            .unwrap(),
        1
    );
    let writer = Arc::new(Writer::new(
        Some(messages.clone()),
        Some(Arc::new(PostgresEventStreamStore::new(pool.clone()))),
    ));
    let topics = Arc::new(Topics {
        writer: writer.clone(),
        fanned_out: Mutex::new(Vec::new()),
    });
    let handler = EventHandler::new(Arc::new(EventDomainService::new(
        topics.clone(),
        Arc::new(Members),
        Arc::new(Seq(AtomicU64::new(1))),
        None,
    )));
    let publisher = Arc::new(PluginStatePublisher::with_window(
        Arc::new(PostgresPluginEntityBindings {
            pool: Arc::new(pool.clone()),
        }),
        Arc::new(InProcessOrchestrator(handler)),
        Duration::from_millis(200),
        Arc::new(PluginStateMetrics::new()),
    ));
    let in_group = PublishScope::Conversation(GROUP);
    let submit = |state| {
        let publisher = publisher.clone();
        async move {
            publisher
                .submit(
                    APP,
                    "example.poll",
                    in_group,
                    state,
                    PublishSource::Invocation,
                )
                .await
                .unwrap()
        }
    };
    let versions = || {
        topics
            .fanned_out
            .lock()
            .unwrap()
            .iter()
            .filter_map(|(event, _)| match &event.payload {
                Some(flare_im_core_protocol_grpc_types::common::event::Payload::PluginState(s)) => {
                    Some(s.version)
                }
                _ => None,
            })
            .collect::<Vec<_>>()
    };

    // Alice votes, then Bob twice within the window: Alice's state goes out at once, Bob's two
    // coalesce into the highest.
    assert_eq!(
        submit(vote(1, [1, 0], 1)).await,
        EntityStatePublishOutcome::Published
    );
    wait_for(|| versions() == [1]).await;
    assert_eq!(
        submit(vote(2, [1, 1], 2)).await,
        EntityStatePublishOutcome::Published
    );
    assert_eq!(
        submit(vote(3, [1, 1], 2)).await,
        EntityStatePublishOutcome::Published
    );
    wait_for(|| versions() == [1, 3]).await;
    // Late and repeated publishes change nothing.
    assert_eq!(
        submit(vote(2, [1, 1], 2)).await,
        EntityStatePublishOutcome::Stale
    );
    assert_eq!(
        submit(vote(3, [1, 1], 2)).await,
        EntityStatePublishOutcome::Duplicate
    );
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(versions(), [1, 3]);

    // A group event is a conversation broadcast: Carol, a member, receives it without a
    // per-member fan-out list; each event has its own seq after the card's.
    let fanned_out = topics.fanned_out.lock().unwrap().clone();
    for (event, recipients) in &fanned_out {
        assert_eq!(event.conversation_id, GROUP);
        assert!(recipients.is_empty(), "group events are broadcast");
    }
    assert_eq!(
        fanned_out
            .iter()
            .map(|(e, _)| e.conversation_seq)
            .collect::<Vec<_>>(),
        [2, 3]
    );

    // A delayed older event (another instance, a redelivery) reaches the writer after v3: it is
    // recorded at its seq, the card keeps v3.
    let mut late = fanned_out[0].0.clone();
    late.conversation_seq = 4;
    late.event_id = "late".into();
    topics
        .publish_event(&verified_publisher_context(APP), late, vec![], GROUP.into())
        .await
        .unwrap();

    // Carol was offline. History: the card carries the latest shared layer; the sender's preset
    // version is gone.
    let reader = PgMessageStorage::new(
        PostgresBaseStorage::from_pool_and_cache(pool.clone(), None)
            .await
            .unwrap(),
        None,
        None,
    );
    let history = reader
        .query_messages_by_seq(&ctx(), GROUP, None, 0, None, 50, false)
        .await
        .unwrap();
    let stored = history
        .iter()
        .find(|m| m.server_id == CARD)
        .expect("card in history");
    assert_eq!(stored.extra["pluginSharedStateVersion"], "3");
    assert_eq!(stored.extra["pluginSharedEntity"], "poll-1");
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&stored.extra["pluginSharedStateJson"]).unwrap(),
        json!({"counts": [1, 1], "voterCount": 2})
    );
    // Offline sync: the plugin state events (type 17) after the card, decoded.
    let events = reader
        .query_events(
            &ctx(),
            APP,
            GROUP,
            1,
            i64::MAX,
            50,
            vec![EventType::EventMessagePluginState as i32],
        )
        .await
        .unwrap();
    let synced: Vec<u64> =
        events
            .iter()
            .map(|event| {
                let event = event.wire_event().expect("event");
                assert_eq!(event.r#type, EventType::EventMessagePluginState as i32);
                let Some(flare_im_core_protocol_grpc_types::common::event::Payload::PluginState(
                    state,
                )) = event.payload
                else {
                    panic!("plugin state payload decodes");
                };
                assert_eq!(state.server_msg_id, CARD);
                state.version
            })
            .collect();
    assert_eq!(
        synced,
        [1, 3, 1],
        "every seq is in the stream; clients keep the highest"
    );
    let side: (i64, String) = sqlx::query_as(
        "SELECT version, values_json FROM message_plugin_states WHERE app_id = $1 AND server_msg_id = $2",
    )
    .bind(APP)
    .bind(CARD)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(side.0, 3);

    // The card is recalled: no more state, and the writer's binding flag says so.
    messages
        .update_message_fsm_state(&ctx(), APP, CARD, "RECALLED", None)
        .await
        .unwrap();
    assert!(
        publisher
            .submit(
                APP,
                "example.poll",
                in_group,
                vote(4, [2, 1], 3),
                PublishSource::Bridge
            )
            .await
            .is_err()
    );
    // The recall committed the plugin's lifecycle notification with it, once.
    messages
        .update_message_fsm_state(&ctx(), APP, CARD, "RECALLED", None)
        .await
        .unwrap();
    let notices: Vec<(String, String, String, Option<String>, String)> = sqlx::query_as(
        "SELECT plugin_id, contribution_id, entity, server_msg_id, reason \
         FROM plugin_entity_lifecycle_outbox WHERE app_id = $1",
    )
    .bind(APP)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        notices,
        [(
            "example.poll".to_string(),
            "example.poll.card".to_string(),
            "poll-1".to_string(),
            Some(CARD.to_string()),
            "recalled".to_string()
        )]
    );
    reset(&pool).await;
}

/// The lifecycle outbox on PostgreSQL: one row per (entity, reason), leased claims, retries and
/// ends; and the platform's own binding of a posted card, which the writer's later registration of
/// the stored card keeps.
#[tokio::test]
#[ignore = "needs FLARE_CORE_PLUGIN_STATE_TEST_DATABASE_URL (a disposable flare_c2_* database from initial/schema.sql)"]
async fn the_lifecycle_outbox_and_platform_bindings_hold_on_postgres() {
    let _serial = SERIAL.lock().await;
    use crate::domain::write_repo::entity_lifecycle::{EntityLifecycleOutbox, LifecycleOutcome};
    use crate::domain::write_repo::plugin_state::PluginEntityBindingStore;
    use crate::infrastructure::postgres_write::entity_lifecycle::PostgresEntityLifecycleOutbox;
    let url = std::env::var("FLARE_CORE_PLUGIN_STATE_TEST_DATABASE_URL").expect("database url");
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    let name: String = sqlx::query_scalar("SELECT current_database()")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(name.starts_with("flare_c2_"), "refusing database {name}");
    reset(&pool).await;
    let pool = Arc::new(pool);
    let outbox = PostgresEntityLifecycleOutbox { pool: pool.clone() };
    outbox.check_schema().await.unwrap();

    for _ in 0..2 {
        outbox
            .enqueue(
                APP,
                "example.poll",
                "example.poll.card",
                "poll-7",
                "post_failed",
                None,
            )
            .await
            .unwrap();
    }
    assert!(
        outbox
            .post_failed(APP, "example.poll", "poll-7")
            .await
            .unwrap()
    );
    assert!(
        !outbox
            .post_failed(APP, "example.poll", "poll-8")
            .await
            .unwrap()
    );
    // A reason value the table does not know is refused.
    assert!(
        outbox
            .enqueue(
                APP,
                "example.poll",
                "example.poll.card",
                "poll-7",
                "deleted",
                None
            )
            .await
            .is_err()
    );
    let ours = |tasks: Vec<crate::domain::write_repo::entity_lifecycle::LifecycleTask>| {
        tasks
            .into_iter()
            .filter(|t| t.app_id == APP)
            .collect::<Vec<_>>()
    };
    let claimed = ours(
        outbox
            .claim_due(100, Duration::from_secs(60))
            .await
            .unwrap(),
    );
    assert_eq!(claimed.len(), 1, "one row per entity and reason");
    let task = &claimed[0];
    assert_eq!(
        (task.entity.as_str(), task.reason.as_str(), task.attempts),
        ("poll-7", "post_failed", 1)
    );
    // Leased: not claimable again until it is handed back.
    assert!(
        ours(
            outbox
                .claim_due(100, Duration::from_secs(60))
                .await
                .unwrap()
        )
        .is_empty()
    );
    outbox
        .retry_after(task.id, Duration::ZERO, "plugin unreachable")
        .await
        .unwrap();
    let again = ours(
        outbox
            .claim_due(100, Duration::from_secs(60))
            .await
            .unwrap(),
    );
    assert_eq!(again.len(), 1);
    assert_eq!(again[0].attempts, 2);
    outbox
        .complete(task.id, LifecycleOutcome::Delivered, None)
        .await
        .unwrap();
    outbox
        .retry_after(task.id, Duration::ZERO, "late")
        .await
        .unwrap();
    assert!(
        ours(
            outbox
                .claim_due(100, Duration::from_secs(60))
                .await
                .unwrap()
        )
        .is_empty()
    );
    let status: String =
        sqlx::query_scalar("SELECT status FROM plugin_entity_lifecycle_outbox WHERE id = $1")
            .bind(task.id)
            .fetch_one(pool.as_ref())
            .await
            .unwrap();
    assert_eq!(status, "delivered", "an ended row stays ended");

    // The platform binds the card it posted; the writer's registration of the stored card and a
    // forged second card of the same entity change nothing.
    let bindings = PostgresPluginEntityBindings { pool: pool.clone() };
    bindings
        .register(
            APP,
            "example.poll",
            "example.poll.card",
            "poll-1",
            CARD,
            GROUP,
        )
        .await
        .unwrap();
    bindings
        .register(
            APP,
            "example.poll",
            "example.poll.card",
            "poll-1",
            "forged",
            GROUP,
        )
        .await
        .unwrap();
    let snapshot = poll_snapshot("http://127.0.0.1:1".into());
    store_projection(pool.as_ref(), &snapshot).await;
    let messages = PostgresMessageStore::from_pool(pool.as_ref().clone());
    messages.store_archive(&ctx(), &card()).await.unwrap();
    assert_eq!(
        messages
            .plugin_entity_bindings()
            .register(&ctx(), APP, &[card()])
            .await
            .unwrap(),
        0
    );
    let bound = bindings
        .bindings(APP, "example.poll", "poll-1")
        .await
        .unwrap();
    assert_eq!(bound.len(), 1);
    assert_eq!(
        (
            bound[0].server_msg_id.as_str(),
            bound[0].conversation_id.as_str()
        ),
        (CARD, GROUP)
    );
    // The card is found by its message (card action checks), with its contribution; a message
    // that is no bound card is not.
    let by_message = bindings
        .binding_by_message(APP, CARD)
        .await
        .unwrap()
        .expect("bound card");
    assert_eq!(
        (
            by_message.plugin_id.as_str(),
            by_message.contribution_id.as_str(),
            by_message.entity.as_str(),
            by_message.conversation_id.as_str(),
            by_message.recalled,
        ),
        ("example.poll", "example.poll.card", "poll-1", GROUP, false)
    );
    assert!(
        bindings
            .binding_by_message(APP, "forged")
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        bindings
            .binding_by_message("app-other", CARD)
            .await
            .unwrap()
            .is_none()
    );

    // An unconfirmed post_failed (outcome unknown): not due before its delay, not counted as
    // given up; a confirmed one for the entity replaces it and is due at once. Recalled rows are
    // never unconfirmed.
    outbox
        .enqueue_unconfirmed(
            APP,
            "example.poll",
            "example.poll.card",
            "poll-9",
            Duration::from_secs(600),
        )
        .await
        .unwrap();
    assert!(
        !outbox
            .post_failed(APP, "example.poll", "poll-9")
            .await
            .unwrap()
    );
    assert!(
        ours(
            outbox
                .claim_due(100, Duration::from_secs(60))
                .await
                .unwrap()
        )
        .is_empty(),
        "not due before the verification delay"
    );
    // A second unknown outcome changes nothing.
    outbox
        .enqueue_unconfirmed(
            APP,
            "example.poll",
            "example.poll.card",
            "poll-9",
            Duration::ZERO,
        )
        .await
        .unwrap();
    assert!(
        ours(
            outbox
                .claim_due(100, Duration::from_secs(60))
                .await
                .unwrap()
        )
        .is_empty()
    );
    outbox
        .enqueue(
            APP,
            "example.poll",
            "example.poll.card",
            "poll-9",
            "post_failed",
            None,
        )
        .await
        .unwrap();
    assert!(
        outbox
            .post_failed(APP, "example.poll", "poll-9")
            .await
            .unwrap()
    );
    let confirmed = ours(
        outbox
            .claim_due(100, Duration::from_secs(60))
            .await
            .unwrap(),
    );
    assert_eq!(confirmed.len(), 1);
    assert_eq!(
        (confirmed[0].entity.as_str(), confirmed[0].unconfirmed),
        ("poll-9", false)
    );
    // An unconfirmed row that the worker ended counts as given up.
    outbox
        .enqueue_unconfirmed(
            APP,
            "example.poll",
            "example.poll.card",
            "poll-10",
            Duration::ZERO,
        )
        .await
        .unwrap();
    let due = ours(
        outbox
            .claim_due(100, Duration::from_secs(60))
            .await
            .unwrap(),
    );
    assert_eq!(due.len(), 1);
    assert!(due[0].unconfirmed);
    assert!(
        !outbox
            .post_failed(APP, "example.poll", "poll-10")
            .await
            .unwrap()
    );
    outbox
        .complete(due[0].id, LifecycleOutcome::Delivered, None)
        .await
        .unwrap();
    assert!(
        outbox
            .post_failed(APP, "example.poll", "poll-10")
            .await
            .unwrap()
    );
    assert!(
        sqlx::query(
            "INSERT INTO plugin_entity_lifecycle_outbox \
             (app_id, plugin_id, contribution_id, entity, reason, unconfirmed) \
             VALUES ($1, 'example.poll', 'example.poll.card', 'poll-11', 'recalled', TRUE)"
        )
        .bind(APP)
        .execute(pool.as_ref())
        .await
        .is_err(),
        "a recall is never unconfirmed"
    );
    reset(&pool).await;
}

/// The writer's domain event for a fanned-out plugin-state event, as its consumer would store it:
/// the app comes from the verified publisher context. Only plugin-state events reach this fake.
fn stored_plugin_state(event: &Event, ctx: &Ctx) -> flare_storage_writer::domain::aggregate::Event {
    use flare_storage_writer::domain::aggregate::{
        Event as StoredEvent, EventPayload, EventType as StoredEventType, PluginStatePayload,
    };
    let Some(flare_im_core_protocol_grpc_types::common::event::Payload::PluginState(state)) =
        &event.payload
    else {
        panic!("only plugin-state events are published here");
    };
    StoredEvent {
        app_id: ctx.app_id().expect("app header").to_string(),
        conversation_id: event.conversation_id.clone(),
        seq: event.conversation_seq,
        r#type: StoredEventType::PluginState,
        created_at_ms: (event.created_at > 0).then_some(event.created_at),
        operator_id: ctx.user_id().unwrap_or_default().to_string(),
        event_seq: None,
        request_id: event.request_id.clone(),
        payload: Some(EventPayload::PluginState(PluginStatePayload {
            server_msg_id: state.server_msg_id.clone(),
            plugin_id: state.plugin_id.clone(),
            entity: state.entity.clone(),
            version: state.version,
            values_json: state.values_json.clone(),
        })),
    }
}
