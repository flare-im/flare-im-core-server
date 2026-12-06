//! Real PG/owned Redis plus controlled receiver ACK. Physical transport is tested by
//! the gateway's receiver test, and only final R6 exercises actual client sockets.
use super::*;
use ed25519_dalek::{
    SigningKey,
    pkcs8::{EncodePrivateKey, EncodePublicKey},
};
use flare_im_core_service_kit::audit_effects::durable::StaffAudit;
use flare_im_server_runtime::{
    SignedActorType, SignedContextIdentity, SignedContextSigner, SignedContextVerifier,
};
use futures_util::StreamExt;
use sqlx::{PgPool, postgres::PgConnectOptions};
use std::{
    path::PathBuf,
    process::{Child, Command, Stdio},
    str::FromStr,
};

struct OwnedRedis {
    child: Child,
    root: PathBuf,
}
impl Drop for OwnedRedis {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.root);
    }
}
fn staff() -> flare_im_core_contracts::Ctx {
    let key = SigningKey::from_bytes(&[88; 32]);
    let signer =
        SignedContextSigner::from_private_key(&key.to_pkcs8_pem(Default::default()).unwrap())
            .unwrap()
            .with_kid("gateway")
            .unwrap();
    let verifier = SignedContextVerifier::from_public_key(
        &key.verifying_key()
            .to_public_key_pem(Default::default())
            .unwrap(),
    )
    .unwrap()
    .require_staff_kid(["gateway"]);
    let token = signer
        .sign(
            &SignedContextIdentity::new(
                SignedActorType::Staff,
                "employee",
                "app-a",
                "online-request",
            )
            .with_staff_grant(None, Some("core:users:kick".into()), 1),
        )
        .unwrap();
    let mut r = tonic::Request::new(());
    flare_im_server_runtime::set_signed_context_token(&mut r, &token).unwrap();
    flare_im_core_service_kit::staff_context::verify_staff_metadata(
        r.metadata(),
        &verifier,
        "core:users:kick",
    )
    .unwrap()
    .ctx
}
#[tokio::test]
#[ignore = "requires explicit owned-test PG and redis-server on PATH"]
async fn command_survives_missing_receiver_tail_failure_and_keeps_new_physical_session() {
    owned_command_fixture(false).await;
}
#[tokio::test]
#[ignore = "requires explicit owned-test PG and redis-server on PATH"]
async fn identity_revocation_requires_ack_preserves_new_sid_and_fences_pending_connect() {
    owned_command_fixture(true).await;
}
async fn owned_command_fixture(identity: bool) {
    let url = std::env::var("FLARE_CORE_FUNCTIONAL_PG_ADMIN_URL").unwrap();
    let root = PathBuf::from("/tmp").join(format!("flare-online-audit-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&root).unwrap();
    let socket = root.join("redis.sock");
    let child = Command::new("redis-server")
        .args([
            "--port",
            "0",
            "--save",
            "",
            "--appendonly",
            "no",
            "--unixsocket",
        ])
        .arg(&socket)
        .args(["--unixsocketperm", "700"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let owned = OwnedRedis { child, root };
    let redis_url = format!("redis+unix://{}", socket.display());
    let client = Arc::new(redis::Client::open(redis_url.clone()).unwrap());
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if client.get_multiplexed_async_connection().await.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let admin = PgPool::connect(&url).await.unwrap();
    let name = format!("flare_online_audit_test_{}", uuid::Uuid::new_v4().simple());
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
        .execute(&admin)
        .await
        .unwrap();
    let pool = Arc::new(
        PgPool::connect_with(PgConnectOptions::from_str(&url).unwrap().database(&name))
            .await
            .unwrap(),
    );
    let run = pool.clone();
    let result = tokio::spawn(async move {
        if identity {
            check_identity_commands(run, client, redis_url).await;
        } else {
            check_commands(run, client, redis_url).await;
        }
    })
    .await;
    pool.close().await;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP DATABASE {name} WITH (FORCE)"
    )))
    .execute(&admin)
    .await
    .unwrap();
    admin.close().await;
    drop(owned);
    if let Err(error) = result {
        std::panic::resume_unwind(error.into_panic());
    }
}
/// core_audit_outbox and online_kick_commands, as the initial model defines them.
async fn create_tables(pool: &PgPool) {
    let schema = include_str!("../../../../../../initial/schema.sql");
    for (start, end) in [
        (
            "CREATE TABLE command_idempotency (",
            "CREATE TABLE IF NOT EXISTS plugin_namespaces (",
        ),
        (
            "CREATE TABLE core_audit_outbox (",
            "CREATE TABLE media_read_grants (",
        ),
        (
            "CREATE TABLE online_kick_commands (",
            "-- Send idempotency ledger:",
        ),
    ] {
        let from = schema.find(start).unwrap();
        let to = from + schema[from..].find(end).unwrap();
        sqlx::raw_sql(sqlx::AssertSqlSafe(&schema[from..to]))
            .execute(pool)
            .await
            .unwrap();
    }
}
async fn check_commands(pool: Arc<PgPool>, client: Arc<redis::Client>, url: String) {
    create_tables(&pool).await;
    let config = RedisSessionSettings {
        ttl_seconds: 3600,
        redis_url: url.clone(),
        kick_redis_url: url,
        kick_channel: "owned:kick".into(),
    };
    let repo = RedisConversationRepository::new(client.clone(), config.clone())
        .with_command_pool(pool.clone());
    let mut record = RedisConnectionRecord {
        app_id: "app-a".into(),
        conversation_id: "11111111-1111-4111-8111-111111111111".into(),
        gateway_id: "gateway-a".into(),
        server_id: "server-a".into(),
        device_id: "device".into(),
        device_platform: "desktop".into(),
        connection_id: "physical-old".into(),
        created_at: 1,
        last_seen: 1,
        device_priority: 2,
        token_version: 1,
        identity_session_id: None,
        app_state: DeviceAppState::Active,
        attention: DeviceAttention::Unspecified,
        state_since_ms: 1,
        badge: 0,
    };
    let mut redis = client.get_multiplexed_async_connection().await.unwrap();
    let _: () = redis
        .hset(
            RedisConversationRepository::connection_key("app-a", "user"),
            "11111111-1111-4111-8111-111111111111",
            serde_json::to_string(&record).unwrap(),
        )
        .await
        .unwrap();
    let ctx = staff();
    // Source intent failure must precede any irreversible publication or projection removal.
    sqlx::raw_sql("CREATE FUNCTION reject_command() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'owned command fault'; END $$; CREATE TRIGGER reject_command BEFORE INSERT ON online_kick_commands FOR EACH ROW EXECUTE FUNCTION reject_command()").execute(&*pool).await.unwrap();
    // Explicit values below keep the borrowed IDs alive across awaited command scopes.
    let session = ConnectionId::from_string("11111111-1111-4111-8111-111111111111".into()).unwrap();
    let user = UserId::new("user".into()).unwrap();
    assert!(
        repo.remove_connection_for_kick("app-a", &session, &user, "DEVICE_KICKED")
            .staff_audit(&ctx, "signaling-online")
            .await
            .is_err()
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM online_kick_commands")
            .fetch_one(&*pool)
            .await
            .unwrap(),
        0
    );
    sqlx::raw_sql(
        "DROP TRIGGER reject_command ON online_kick_commands; DROP FUNCTION reject_command()",
    )
    .execute(&*pool)
    .await
    .unwrap();
    assert!(
        repo.remove_connection_for_kick("app-a", &session, &user, "DEVICE_KICKED")
            .staff_audit(&ctx, "signaling-online")
            .await
            .is_err()
    );
    let id: String = sqlx::query_scalar("SELECT id::text FROM online_kick_commands")
        .fetch_one(&*pool)
        .await
        .unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM core_audit_outbox")
            .fetch_one(&*pool)
            .await
            .unwrap(),
        0,
        "no ACK is not a confirmed effect"
    );
    let still: Option<String> = redis
        .hget(
            RedisConversationRepository::connection_key("app-a", "user"),
            "11111111-1111-4111-8111-111111111111",
        )
        .await
        .unwrap();
    assert!(still.is_some());
    // Reconstruct owner after an interrupted request. Addressed receiver returns only
    // the stored old physical target, not the user's replacement login.
    drop(repo);
    record.connection_id = "physical-new".into();
    let _: () = redis
        .hset(
            RedisConversationRepository::connection_key("app-a", "user"),
            "11111111-1111-4111-8111-111111111111",
            serde_json::to_string(&record).unwrap(),
        )
        .await
        .unwrap();
    let repo = Arc::new(
        RedisConversationRepository::new(client.clone(), config).with_command_pool(pool.clone()),
    );
    let mut sub = client.get_async_pubsub().await.unwrap();
    sub.subscribe("owned:kick").await.unwrap();
    let receiver_client = client.clone();
    let receiver = tokio::spawn(async move {
        let mut stream = sub.on_message();
        let msg = stream.next().await.unwrap();
        let payload: String = msg.get_payload().unwrap();
        let value: Value = serde_json::from_str(&payload).unwrap();
        assert_eq!(value["connection_id"], "physical-old");
        assert_eq!(value["target_gateway"], "gateway-a");
        let mut conn = receiver_client
            .get_multiplexed_async_connection()
            .await
            .unwrap();
        let _: () = conn
            .set_ex(
                format!(
                    "owned:kick:receipt:{}",
                    value["command_id"].as_str().unwrap()
                ),
                "physical-old",
                86400,
            )
            .await
            .unwrap();
    });
    sqlx::raw_sql("CREATE FUNCTION reject_audit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'owned audit fault'; END $$; CREATE TRIGGER reject_audit BEFORE INSERT ON core_audit_outbox FOR EACH ROW EXECUTE FUNCTION reject_audit()").execute(&*pool).await.unwrap();
    assert!(repo.advance_command(&id).await.is_err());
    receiver.await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM online_kick_commands WHERE completed_at IS NULL"
        )
        .fetch_one(&*pool)
        .await
        .unwrap(),
        1
    );
    sqlx::raw_sql("DROP TRIGGER reject_audit ON core_audit_outbox; DROP FUNCTION reject_audit()")
        .execute(&*pool)
        .await
        .unwrap();
    sqlx::query("UPDATE online_kick_commands SET next_at=clock_timestamp()")
        .execute(&*pool)
        .await
        .unwrap();
    let (stop, shutdown) = tokio::sync::oneshot::channel();
    let runner = repo.clone();
    let run_pool = pool.clone();
    let task = tokio::spawn(async move {
        runner
            .run_commands(
                run_pool,
                AuditEffects::disabled("signaling-online"),
                async {
                    let _ = shutdown.await;
                },
            )
            .await;
    });
    tokio::time::timeout(Duration::from_secs(4), async {
        loop {
            if sqlx::query_scalar::<_, i64>(
                "SELECT count(*) FROM online_kick_commands WHERE completed_at IS NOT NULL",
            )
            .fetch_one(&*pool)
            .await
            .unwrap()
                == 1
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .unwrap();
    stop.send(()).unwrap();
    task.await.unwrap();
    assert!(repo.advance_command(&id).await.unwrap());
    let value: Value = sqlx::query_scalar("SELECT payload FROM core_audit_outbox")
        .fetch_one(&*pool)
        .await
        .unwrap();
    assert_eq!(value["aggregate_id"], "physical-old");
    assert_eq!(value["actor_id"], "employee");
    assert_eq!(value["permission"], "core:users:kick");
    assert_eq!(value["request_id"], "online-request");
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM core_audit_outbox")
            .fetch_one(&*pool)
            .await
            .unwrap(),
        1
    );
    let current: String = redis
        .hget(
            RedisConversationRepository::connection_key("app-a", "user"),
            "11111111-1111-4111-8111-111111111111",
        )
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&current).unwrap()["connection_id"],
        "physical-new"
    );

    use crate::domain::write_repo::staff_kick::{KickTarget, StaffKick};
    let mut command = StaffKick {
        app: "app-a",
        employee: "employee",
        key: "retry-same-user",
        reason: "incident review",
        target: KickTarget::User { user: "user" },
    };
    let first = repo
        .plan_staff_kick(&command)
        .staff_audit(&ctx, "signaling-online")
        .await
        .unwrap();
    assert_eq!(first.targets.len(), 1);
    record.connection_id = "physical-newer".into();
    let _: () = redis
        .hset(
            RedisConversationRepository::connection_key("app-a", "user"),
            "11111111-1111-4111-8111-111111111111",
            serde_json::to_string(&record).unwrap(),
        )
        .await
        .unwrap();
    let replay = repo
        .plan_staff_kick(&command)
        .staff_audit(&ctx, "signaling-online")
        .await
        .unwrap();
    assert_eq!(replay.targets[0].command_id, first.targets[0].command_id);
    assert_eq!(replay.cutoff_ms, first.cutoff_ms);
    command.reason = "a different command";
    let conflict = repo
        .plan_staff_kick(&command)
        .staff_audit(&ctx, "signaling-online")
        .await
        .err()
        .unwrap();
    assert_eq!(
        conflict.code(),
        Some(flare_im_server_runtime::error::ErrorCode::HttpConflict)
    );
    let physical: String =
        sqlx::query_scalar("SELECT physical_id FROM online_kick_commands WHERE id=$1::uuid")
            .bind(&first.targets[0].command_id)
            .fetch_one(&*pool)
            .await
            .unwrap();
    assert_eq!(physical, "physical-new");
}

async fn check_identity_commands(pool: Arc<PgPool>, client: Arc<redis::Client>, url: String) {
    create_tables(&pool).await;
    let config = RedisSessionSettings {
        ttl_seconds: 3600,
        redis_url: url.clone(),
        kick_redis_url: url,
        kick_channel: "owned:identity-kick".into(),
    };
    let repo =
        RedisConversationRepository::new(client.clone(), config).with_command_pool(pool.clone());
    let old_sid = uuid::Uuid::new_v4().to_string();
    let new_sid = uuid::Uuid::new_v4().to_string();
    let make = |physical: &str, created_at, sid: Option<String>| RedisConnectionRecord {
        app_id: "app-a".into(),
        conversation_id: uuid::Uuid::new_v4().to_string(),
        gateway_id: "identity-gateway".into(),
        server_id: "identity-server".into(),
        device_id: physical.into(),
        device_platform: "test".into(),
        connection_id: physical.into(),
        created_at,
        last_seen: 1,
        device_priority: 2,
        token_version: 0,
        identity_session_id: sid,
        app_state: DeviceAppState::Active,
        attention: DeviceAttention::Unspecified,
        state_since_ms: created_at,
        badge: 0,
    };
    let old = make("physical-old", 1, Some(old_sid.clone()));
    let new = make("physical-new", 1, Some(new_sid.clone()));
    let legacy = make("legacy-old", 10, None);
    let future = make("legacy-later", 101, None);
    let key = RedisConversationRepository::connection_key("app-a", "identity-user");
    let mut redis = client.get_multiplexed_async_connection().await.unwrap();
    for record in [&old, &new, &legacy, &future] {
        let _: () = redis
            .hset(
                &key,
                &record.conversation_id,
                serde_json::to_string(record).unwrap(),
            )
            .await
            .unwrap();
    }
    let mut other = old.clone();
    other.app_id = "app-b".into();
    other.connection_id = "other-app".into();
    let _: () = redis
        .hset(
            RedisConversationRepository::connection_key("app-b", "identity-user"),
            &other.conversation_id,
            serde_json::to_string(&other).unwrap(),
        )
        .await
        .unwrap();
    let user = UserId::new("identity-user".into()).unwrap();
    let originals = vec![old_sid.clone()];
    // No addressed receiver ACK means deferred delivery, not success. Tombstones
    // already serialize with admission and the exact durable target is retained.
    assert!(
        repo.revoke_identity_sessions(
            "app-a",
            &user,
            &originals,
            100,
            "fixed-identity-intent",
            "business-integration",
            "owned-key"
        )
        .await
        .is_err()
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM online_kick_commands WHERE completed_at IS NULL"
        )
        .fetch_one(&*pool)
        .await
        .unwrap(),
        1
    );
    let mut sub = client.get_async_pubsub().await.unwrap();
    sub.subscribe("owned:identity-kick").await.unwrap();
    let receiver_client = client.clone();
    let (stop, mut shutdown) = tokio::sync::oneshot::channel();
    let receiver = tokio::spawn(async move {
        let mut stream = sub.on_message();
        loop {
            tokio::select! {
                _=&mut shutdown=>break,
                msg=stream.next()=>{
                    let value:Value=serde_json::from_str(&msg.unwrap().get_payload::<String>().unwrap()).unwrap();
                    let physical=value["connection_id"].as_str().unwrap();
                    assert!(matches!(physical,"physical-old"|"legacy-old"),"new/other app sessions must never be targeted");
                    assert_eq!(value["app_id"],"app-a");assert_eq!(value["reason"],"TOKEN_REVOKED");
                    let mut redis=receiver_client.get_multiplexed_async_connection().await.unwrap();
                    let _:()=redis.set_ex(format!("owned:identity-kick:receipt:{}",value["command_id"].as_str().unwrap()),physical,60).await.unwrap();
                }
            }
        }
    });
    assert_eq!(
        repo.revoke_identity_sessions(
            "app-a",
            &user,
            &originals,
            100,
            "fixed-identity-intent",
            "business-integration",
            "owned-key"
        )
        .await
        .unwrap(),
        2
    );
    assert_eq!(
        repo.revoke_identity_sessions(
            "app-a",
            &user,
            &originals,
            100,
            "fixed-identity-intent",
            "business-integration",
            "owned-key"
        )
        .await
        .unwrap(),
        0
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM online_kick_commands")
            .fetch_one(&*pool)
            .await
            .unwrap(),
        2
    );
    let records: HashMap<String, String> = redis.hgetall(&key).await.unwrap();
    assert_eq!(records.len(), 2);
    assert!(
        records.contains_key(&new.conversation_id) && records.contains_key(&future.conversation_id)
    );
    let other_count: usize = redis
        .hlen(RedisConversationRepository::connection_key(
            "app-b",
            "identity-user",
        ))
        .await
        .unwrap();
    assert_eq!(other_count, 1);
    let evidence: Vec<Value> = sqlx::query_scalar("SELECT payload FROM core_audit_outbox")
        .fetch_all(&*pool)
        .await
        .unwrap();
    assert_eq!(evidence.len(), 2);
    for row in evidence {
        assert_eq!(row["actor_type"], "service");
        assert_eq!(row["actor_id"], "business-integration");
        assert_eq!(row["credential_id"], "internal-key:owned-key");
        assert_eq!(row["request_id"], "fixed-identity-intent", "owned-key");
    }
    let old_id = ConnectionId::from_string(old.conversation_id.clone()).unwrap();
    assert!(
        repo.touch_connection("app-a", &old_id, &user)
            .await
            .is_err()
    );
    assert!(
        !redis
            .hexists::<_, _, bool>(&key, old_id.as_str())
            .await
            .unwrap(),
        "retired heartbeat must not reinsert its record"
    );
    let new_id = ConnectionId::from_string(new.conversation_id.clone()).unwrap();
    repo.touch_connection("app-a", &new_id, &user)
        .await
        .unwrap();
    let connection = RedisConversationRepository::connection_from_record(&user, old).unwrap();
    assert!(
        repo.admit_connection(
            &connection,
            "suspended-old-connect",
            crate::domain::aggregate::DeviceConflictStrategy::Coexist,
            10
        )
        .await
        .is_err()
    );
    let newer = make("newer", 102, Some(uuid::Uuid::new_v4().to_string()));
    let connection = RedisConversationRepository::connection_from_record(&user, newer).unwrap();
    repo.admit_connection(
        &connection,
        "newer-physical",
        crate::domain::aggregate::DeviceConflictStrategy::Coexist,
        10,
    )
    .await
    .unwrap();
    assert_eq!(
        repo.revoke_identity_sessions(
            "app-a",
            &user,
            &originals,
            100,
            "fixed-identity-intent",
            "business-integration",
            "owned-key"
        )
        .await
        .unwrap(),
        0
    );
    stop.send(()).unwrap();
    receiver.await.unwrap();
}
