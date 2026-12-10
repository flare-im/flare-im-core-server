use super::*;
use crate::application::commands::capability_dispatch::DispatchCapability;
use crate::application::handlers::command::capability_dispatch::{
    CapabilityDispatchHandler, CapabilityInvocationMetrics, DispatchFailure, DispatchLimits,
};
use crate::infrastructure::adapters::capability::{
    CapabilityExtensionRegistry, DispatchRateLimiter,
};
use crate::infrastructure::adapters::plugin_invocation_grpc::PluginInvocationGrpcAdapter;
use crate::infrastructure::postgres_write::capability_audit::PostgresCapabilityAuditLog;
use sqlx::PgPool;
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};

#[tokio::test]
#[ignore = "requires explicitly owned PostgreSQL through FLARE_CORE_FUNCTIONAL_PG_ADMIN_URL"]
async fn audited_commands_persist_results_without_payload_and_queries_leave_no_rows() {
    let url = std::env::var("FLARE_CORE_FUNCTIONAL_PG_ADMIN_URL").expect("owned PostgreSQL");
    let admin = PgPool::connect(&url).await.unwrap();
    let database = format!("flare_dispatch_test_{}", uuid::Uuid::new_v4().simple());
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {database}")))
        .execute(&admin)
        .await
        .unwrap();
    let options = url.parse::<PgConnectOptions>().unwrap().database(&database);
    let pool = PgPoolOptions::new().connect_with(options).await.unwrap();
    let outcome = tokio::spawn(verify_audit(pool.clone())).await;
    pool.close().await;
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP DATABASE {database}")))
        .execute(&admin)
        .await
        .unwrap();
    outcome.unwrap();
}

async fn verify_audit(pool: PgPool) {
    // Use the production table DDL without needing unrelated Core extensions in this test DB.
    let schema = include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../initial/schema.sql"
    ));
    let (_, body) = schema
        .split_once("CREATE TABLE capability_audit_log (")
        .unwrap();
    let (columns, _) = body.split_once(");").unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE TABLE capability_audit_log ({columns});"
    )))
    .execute(&pool)
    .await
    .unwrap();

    let plugin = PluginServer::start(Arc::new(|_, _| Ok(Value::Null))).await;
    let command_snapshot = snapshot(plugin.authority.clone());
    let reader = Arc::new(Projection(Mutex::new(Some(command_snapshot.clone()))));
    let routes = Arc::new(
        PluginRouteBook::new()
            .with_plugin_invocation(Arc::new(
                PluginInvocationGrpcAdapter::plaintext_loopback_fixture(),
            ))
            .with_runtime_authorization(
                reader.clone(),
                Some(Arc::new(
                    PluginCallSigner::new("call".into(), [29; 32]).unwrap(),
                )),
            ),
    );
    let handler = CapabilityDispatchHandler::new(
        Arc::new(CapabilityExtensionRegistry::new()),
        routes,
        policy(),
        Some(Arc::new(DispatchRateLimiter::new(2))),
        DispatchLimits {
            max_payload_json_bytes: 1024,
            dispatch_timeout: Duration::from_secs(3),
            plugin_call_timeout: Duration::from_secs(2),
        },
        Arc::new(CapabilityInvocationMetrics::default()),
    )
    .with_audit(Some(Arc::new(PostgresCapabilityAuditLog::new(Arc::new(
        pool.clone(),
    )))));
    let ctx = identity(SignedActorType::User);
    let command = DispatchCapability {
        capability_id: "example.echo.run".into(),
        app_id: "app-a".into(),
        user_id: Some("u1".into()),
        conversation_id: None,
        request_id: Some("r1".into()),
        message_id: None,
        payload_json: r#"{"auditMustNotStore":"payload-marker"}"#.into(),
    };
    assert!(
        handler
            .dispatch(&ctx, command.clone())
            .await
            .unwrap()
            .success
    );
    // The signed manifest determines whether to audit successful and rate-limited requests.
    let mut manifest: Value = serde_json::from_str(&echo_manifest()).unwrap();
    manifest["capabilities"][0]["operations"][0]["http"]["method"] = "GET".into();
    let query_snapshot = snapshot_for_manifest(plugin.authority.clone(), manifest.to_string());
    *reader.0.lock().unwrap() = Some(query_snapshot.clone());
    assert!(
        handler
            .dispatch(&ctx, command.clone())
            .await
            .unwrap()
            .success
    );
    *reader.0.lock().unwrap() = Some(command_snapshot);
    let failure = handler.dispatch(&ctx, command.clone()).await.unwrap_err();
    let DispatchFailure::Capability(CapabilityError::Flare(error)) = failure else {
        panic!("expected rate limiting, got {failure:?}");
    };
    assert!(error.is_retryable());
    *reader.0.lock().unwrap() = Some(query_snapshot);
    assert!(handler.dispatch(&ctx, command).await.is_err());
    assert_eq!(plugin.calls().len(), 2);

    let rows: Vec<(String, String, String, String, Value)> = sqlx::query_as(
        "SELECT action, app_id, actor_id, capability_id, detail FROM capability_audit_log ORDER BY id",
    ).fetch_all(&pool).await.unwrap();
    assert_eq!(rows.len(), 2);
    for ((action, app, user, operation, detail), code) in rows.iter().zip(["OK", error.reason()]) {
        assert_eq!(
            (
                action.as_str(),
                app.as_str(),
                user.as_str(),
                operation.as_str()
            ),
            ("plugin_command_dispatch", "app-a", "u1", "example.echo.run")
        );
        assert_eq!(detail["actorKind"], "user");
        assert_eq!(detail["pluginId"], "example.echo");
        assert_eq!(detail["requestId"], "r1");
        assert_eq!(detail["resultCode"], code);
        assert!(detail["durationMs"].is_u64());
        assert_eq!(detail.as_object().unwrap().len(), 5);
    }
}
