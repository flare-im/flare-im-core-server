//! Functional owner tests in a fresh nonce PG database. No existing store, migrations,
//! running services, broker, HTTP/gRPC transport or full-stack acceptance is implied.
use crate::application::handlers::command::plugin_route_book::PluginRouteBook;
use crate::infrastructure::postgres_read::capability_policy::PostgresCapabilityPolicy;
use crate::infrastructure::postgres_write::hook_config::PostgresHookConfigRepository;
use crate::interface::grpc::HookManagementGrpcServer;
use ed25519_dalek::{SigningKey, pkcs8::EncodePrivateKey};
use flare_im_core_protocol_grpc::capability::{
    hook_management_service_server::HookManagementService, *,
};
use flare_im_core_service_kit::audit_effects::durable::{EvidencePublisher, StaffAudit, drain_one};
use flare_im_server_runtime::{
    SignedActorType, SignedContextIdentity, SignedContextSigner,
    auth::management::{DEPLOYMENT_SCOPE_APP, permission::HOOKS_DEPLOYMENT_WRITE},
    context::{Context, Ctx},
};
use sqlx::{
    ConnectOptions, PgPool,
    postgres::{PgConnectOptions, PgPoolOptions},
};
use std::{
    future::Future,
    str::FromStr,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tonic::{Code, Request};

fn request<T>(body: T, app: &str, permission: &str, key: &str) -> Request<T> {
    let private = SigningKey::from_bytes(&[92; 32])
        .to_pkcs8_pem(Default::default())
        .unwrap();
    let (signer, verifier) = SignedContextSigner::local_pair(
        &private,
        flare_im_server_runtime::auth::kid::ADMIN_GATEWAY,
    )
    .unwrap();
    let token = signer
        .sign(
            &SignedContextIdentity::new(
                SignedActorType::Staff,
                "employee",
                if app == DEPLOYMENT_SCOPE_APP { "" } else { app },
                "signed-owner-request",
            )
            .with_staff_grant(None, Some(permission.into()), 1)
            .with_reason("audit test"),
        )
        .unwrap();
    let mut request = Request::new(body);
    flare_im_server_runtime::set_signed_context_token(&mut request, &token).unwrap();
    let context =
        flare_im_server_runtime::grpc::middleware::signed_context::verify_signed_context_metadata(
            request.metadata(),
            &verifier,
        )
        .unwrap();
    request.metadata_mut().remove("x-flare-ctx");
    request
        .metadata_mut()
        .insert("idempotency-key", key.parse().unwrap());
    request.extensions_mut().insert(context);
    request
}

fn create(name: &str) -> CreateManagedHookRequest {
    CreateManagedHookRequest {
        name: name.into(),
        hook_type: "pre_send".into(),
        transport: Some(HookTransportInput {
            r#type: "webhook".into(),
            endpoint: "http://127.0.0.1:9/hook".into(),
            timeout_ms: 500,
            ..Default::default()
        }),
        ..Default::default()
    }
}

async fn database<F, Fut>(work: F)
where
    F: FnOnce(Arc<PgPool>, String) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    let url = std::env::var("FLARE_CORE_FUNCTIONAL_PG_ADMIN_URL")
        .expect("explicit owned-test PG required");
    let admin = PgPool::connect(&url)
        .await
        .expect("owned-test PG connection");
    let name = format!("flare_core_audit_test_{}", uuid::Uuid::new_v4().simple());
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
        .execute(&admin)
        .await
        .unwrap();
    let options = PgConnectOptions::from_str(&url).unwrap().database(&name);
    let url = options.to_url_lossy().to_string();
    let pool = Arc::new(
        PgPoolOptions::new()
            .max_connections(8)
            .connect_with(options)
            .await
            .unwrap(),
    );
    let run = pool.clone();
    let outcome = tokio::spawn(async move {
        let schema = include_str!("../../../../../initial/schema.sql");
        for (start, end) in [
            (
                "CREATE TABLE hook_configs",
                "-- FLARE_EXTRACT:END_HOOK_CAPABILITY",
            ),
            (
                "CREATE TABLE core_audit_outbox (",
                "CREATE TABLE media_read_grants (",
            ),
        ] {
            let from = schema.find(start).unwrap();
            let to = from + schema[from..].find(end).unwrap();
            sqlx::raw_sql(sqlx::AssertSqlSafe(&schema[from..to]))
                .execute(&*run)
                .await
                .unwrap();
        }
        sqlx::raw_sql(flare_im_server_runtime::storage::command_idempotency::TABLE_DDL)
            .execute(&*run)
            .await
            .unwrap();
        work(run, url).await;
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
    if let Err(error) = outcome {
        std::panic::resume_unwind(error.into_panic());
    }
}
async fn effects(pool: &PgPool) -> Vec<serde_json::Value> {
    sqlx::query_scalar::<_, String>("SELECT payload::text FROM core_audit_outbox ORDER BY event_id")
        .fetch_all(pool)
        .await
        .unwrap()
        .into_iter()
        .map(|value| serde_json::from_str(&value).unwrap())
        .collect()
}
async fn facts(pool: &PgPool) -> Vec<String> {
    let mut rows = vec![];
    for table in [
        "hook_configs",
        "capability_app_switches",
        "core_audit_outbox",
    ] {
        rows.push(sqlx::query_scalar(sqlx::AssertSqlSafe(format!("SELECT COALESCE(jsonb_agg(to_jsonb(t) ORDER BY to_jsonb(t)::text),'[]'::jsonb)::text FROM {table} t"))).fetch_one(pool).await.unwrap());
    }
    rows
}
async fn reject(pool: &PgPool, enabled: bool) {
    let ddl = if enabled {
        "CREATE FUNCTION reject_audit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'owned audit fault'; END $$; CREATE TRIGGER reject_audit BEFORE INSERT ON core_audit_outbox FOR EACH ROW EXECUTE FUNCTION reject_audit()"
    } else {
        "DROP TRIGGER reject_audit ON core_audit_outbox; DROP FUNCTION reject_audit()"
    };
    sqlx::raw_sql(ddl).execute(pool).await.unwrap();
}
async fn atomic_failure<T, E>(pool: &PgPool, work: impl Future<Output = Result<T, E>>) {
    reject(pool, true).await;
    let before = facts(pool).await;
    assert!(
        work.await.is_err(),
        "audit-tail failure must reject owner command"
    );
    assert!(
        facts(pool).await == before,
        "owner facts and evidence must roll back together"
    );
    reject(pool, false).await;
}

#[tokio::test]
#[ignore = "requires explicit owned-test FLARE_CORE_FUNCTIONAL_PG_ADMIN_URL"]
async fn normal_staff_rpc_writes_commit_source_evidence_and_tail_failures_roll_back() {
    database(|pool, url| async move {
        let repository = Arc::new(PostgresHookConfigRepository::new(&url).await.unwrap());
        let executions = Arc::new(
            crate::infrastructure::postgres_read::hook_executions::PostgresHookExecutionRepository::new(pool.clone()),
        );
        let server = HookManagementGrpcServer::new(
            Some(Arc::new(crate::application::handlers::command::hook_config::HookConfigCommandHandler::new(
                repository.clone(),
                repository.clone(),
                Arc::new(crate::infrastructure::adapters::hook_probe::GrpcHookProbe::new(Default::default())),
            ))),
            Some(Arc::new(crate::application::handlers::query::hook_config::HookConfigQueryHandler::new(
                repository, executions,
            ))),
        );
        let create_request = |name| request(
            create(name), DEPLOYMENT_SCOPE_APP, HOOKS_DEPLOYMENT_WRITE, "create-once",
        );
        let input = server.create_hook(create_request("first")).await.unwrap().into_inner();
        assert_eq!(server.create_hook(create_request("first")).await.unwrap().into_inner(), input);
        assert_eq!(server.create_hook(create_request("changed")).await.unwrap_err().code(), Code::AlreadyExists);
        let id = input.hook.unwrap().hook_id;
        atomic_failure(&pool, server.create_hook(request(
            create("rejected"), DEPLOYMENT_SCOPE_APP, HOOKS_DEPLOYMENT_WRITE, "failure",
        ))).await;
        let update = || request(UpdateManagedHookRequest {
            hook_id: id.clone(), name: "renamed".into(), ..Default::default()
        }, DEPLOYMENT_SCOPE_APP, HOOKS_DEPLOYMENT_WRITE, "update-once");
        atomic_failure(&pool, server.update_hook(update())).await;
        server.update_hook(update()).await.unwrap();
        let stored: String = sqlx::query_scalar("SELECT name FROM hook_configs WHERE id=$1")
            .bind(id.parse::<i64>().unwrap())
            .fetch_one(&*pool).await.unwrap();
        assert_eq!(stored, "renamed");
        let status = || request(SetManagedHookStatusRequest {
            hook_id: id.clone(), enabled: Some(false),
        }, DEPLOYMENT_SCOPE_APP, HOOKS_DEPLOYMENT_WRITE, "status-once");
        atomic_failure(&pool, server.set_hook_status(status())).await;
        server.set_hook_status(status()).await.unwrap();
        let count = effects(&pool).await.len();
        server.set_hook_status(status()).await.unwrap();
        assert_eq!(effects(&pool).await.len(), count);
        let before = facts(&pool).await;
        let denied = server.delete_hook(request(
            ManagedHookId { hook_id: id.clone() }, "app-b", "core:hooks:write", "delete-once",
        )).await.unwrap_err();
        assert_eq!(denied.code(), Code::PermissionDenied);
        assert!(before == facts(&pool).await);
        let remove = || request(
            ManagedHookId { hook_id: id.clone() }, DEPLOYMENT_SCOPE_APP, HOOKS_DEPLOYMENT_WRITE, "delete-once",
        );
        atomic_failure(&pool, server.delete_hook(remove())).await;
        let deleted = server.delete_hook(remove()).await.unwrap().into_inner();
        assert_eq!(server.delete_hook(remove()).await.unwrap().into_inner(), deleted);

        use crate::interface::grpc::CapabilityAdminGrpcServer;
        use crate::infrastructure::postgres_write::app_projection::PostgresAppProjectionRepository;
        use flare_im_core_protocol_grpc::capability::capability_admin_service_server::CapabilityAdminService;
        let policy: Arc<dyn crate::domain::ports::capability::CapabilityPolicyBackend> =
            Arc::new(PostgresCapabilityPolicy::new(pool.clone()));
        let admin = CapabilityAdminGrpcServer::<PostgresAppProjectionRepository>::new(
            Arc::new(crate::application::handlers::query::app_admin::AppAdminQueryHandler::new(
                Arc::clone(&policy),
                None,
                Arc::new(PluginRouteBook::default()),
            )),
            Arc::new(crate::application::handlers::command::capability_switch::AppCapabilitySwitchHandler::new(
                policy, None, None,
            )),
        );
        let switch = || request(
            AdminCapabilitySwitchRequest { capability_id: "example.poll".into(), enabled: Some(true) },
            "app-a", "core:capabilities:write", "switch-once",
        );
        atomic_failure(&pool, admin.set_app_capability_switch(switch())).await;
        admin.set_app_capability_switch(switch()).await.unwrap();
        admin.set_app_capability_switch(switch()).await.unwrap();
        let mut changed = switch();
        changed.get_mut().enabled = Some(false);
        assert_eq!(admin.set_app_capability_switch(changed).await.unwrap_err().code(), Code::AlreadyExists);

        let rows = effects(&pool).await;
        assert_eq!(rows.len(), 5);
        for row in rows {
            assert_eq!(row["request_id"], "signed-owner-request");
            assert_eq!(row["actor_id"], "employee");
            assert_eq!(row["actor_type"], "staff");
            assert_eq!(row["source"], "flare-capability");
            assert_eq!(row["outcome"], "committed");
            let (scope, permission) = match row["aggregate"].as_str().unwrap() {
                "hook_config" => (DEPLOYMENT_SCOPE_APP, HOOKS_DEPLOYMENT_WRITE),
                "capability_switch" => ("app-a", "core:capabilities:write"),
                _ => panic!("unexpected owner aggregate"),
            };
            assert_eq!(row["scope"], scope);
            assert_eq!(row["permission"], permission);
            for field in [
                "body",
                "headers",
                "metadata",
                "transport",
                "token",
                "secret",
                "reason",
            ] {
                assert!(row.get(field).is_none());
            }
        }
        // Capability only writes configuration; Message Ingest loads it (and rejects a bad row
        // there). A row the runtime cannot read is still a committed fact with its evidence.
        // Deliberately corrupt this private fixture's selector inside the source insert.
        sqlx::raw_sql("CREATE FUNCTION broken_selector() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.selector_config = '{\"apps\":5}'::jsonb; RETURN NEW; END $$; CREATE TRIGGER broken_selector BEFORE INSERT ON hook_configs FOR EACH ROW EXECUTE FUNCTION broken_selector()")
            .execute(&*pool).await.unwrap();
        server.create_hook(request(create("reload-error"), DEPLOYMENT_SCOPE_APP, HOOKS_DEPLOYMENT_WRITE, "reload-test")).await.unwrap();
        let committed: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM hook_configs WHERE app_id IS NULL AND name='reload-error')").fetch_one(&*pool).await.unwrap();
        assert!(committed);
        assert_eq!(effects(&pool).await.len(), 6, "the five writes above and this one");
    })
    .await;
}

#[derive(Default)]
struct Publisher {
    fail: AtomicBool,
    pending: AtomicBool,
    attempts: Mutex<Vec<(String, String, Vec<u8>)>>,
}
#[async_trait::async_trait]
impl EvidencePublisher for Publisher {
    async fn publish(&self, id: &str, app: &str, payload: Vec<u8>) -> Result<(), ()> {
        self.attempts
            .lock()
            .unwrap()
            .push((id.into(), app.into(), payload));
        if self.pending.load(Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        if self.fail.load(Ordering::SeqCst) {
            Err(())
        } else {
            Ok(())
        }
    }
}

#[tokio::test]
#[ignore = "requires explicit owned-test FLARE_CORE_FUNCTIONAL_PG_ADMIN_URL"]
async fn source_scope_and_queue_survive_failure_cancellation_and_retry_without_identity_drift() {
    database(|pool, _url| async move {
        let carrier = request((), "app-a", "core:hooks:write", "audit-read");
        let staff = flare_im_core_service_kit::staff_context::management_staff(
            &carrier,
            "core:hooks:write",
        )
        .unwrap();
        // Unsigned actors cannot fabricate Staff evidence.
        let forged: Ctx = Arc::new(
            Context::with_request_id("forged")
                .with_user_id("employee")
                .with_app_id("app-a"),
        );
        let enqueue = |pool: Arc<PgPool>, app: &'static str| async move {
            let mut tx = pool.begin().await.unwrap();
            let result = flare_im_core_service_kit::audit_effects::durable::record(
                &mut tx,
                app,
                "hook_config",
                "h1",
                "update",
            )
            .await;
            if result.is_ok() {
                tx.commit().await.unwrap();
            }
            result
        };
        enqueue(pool.clone(), "app-a")
            .staff_audit(&forged, "flare-capability")
            .await
            .unwrap();
        assert!(effects(&pool).await.is_empty());
        assert!(
            enqueue(pool.clone(), "app-b")
                .staff_audit(&staff.ctx, "flare-capability")
                .await
                .is_err()
        );
        assert!(effects(&pool).await.is_empty());
        async {
            assert!(
                tokio::spawn(enqueue(pool.clone(), "app-a"))
                    .await
                    .unwrap()
                    .is_ok()
            );
            assert!(
                effects(&pool).await.is_empty(),
                "spawned tasks do not inherit source attribution"
            );
            enqueue(pool.clone(), "app-a").await.unwrap();
        }
        .staff_audit(&staff.ctx, "flare-capability")
        .await;
        enqueue(pool.clone(), "app-a").await.unwrap();
        assert_eq!(
            effects(&pool).await.len(),
            1,
            "scope must end with the command"
        );

        let publisher = Publisher::default();
        publisher.fail.store(true, Ordering::SeqCst);
        assert!(drain_one(&pool, &publisher).await.unwrap());
        let pending: (i32, bool) =
            sqlx::query_as("SELECT attempts,delivered_at IS NULL FROM core_audit_outbox")
                .fetch_one(&*pool)
                .await
                .unwrap();
        assert_eq!(pending, (1, true));
        sqlx::query("UPDATE core_audit_outbox SET next_at=clock_timestamp()")
            .execute(&*pool)
            .await
            .unwrap();
        publisher.pending.store(true, Ordering::SeqCst);
        assert!(
            tokio::time::timeout(Duration::from_millis(50), drain_one(&pool, &publisher))
                .await
                .is_err()
        );
        publisher.pending.store(false, Ordering::SeqCst);
        publisher.fail.store(false, Ordering::SeqCst);
        assert!(drain_one(&pool, &publisher).await.unwrap());
        assert!(!drain_one(&pool, &publisher).await.unwrap());
        {
            let attempts = publisher.attempts.lock().unwrap();
            assert_eq!(attempts.len(), 3);
            assert!(
                attempts.iter().all(|attempt| attempt == &attempts[0]),
                "same ID, scope and wire bytes on every attempt"
            );
        }
        let delivered: bool =
            sqlx::query_scalar("SELECT delivered_at IS NOT NULL FROM core_audit_outbox")
                .fetch_one(&*pool)
                .await
                .unwrap();
        assert!(delivered);
    })
    .await;
}
