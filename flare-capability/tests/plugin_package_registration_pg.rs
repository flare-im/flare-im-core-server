use std::sync::Arc;

use flare_capability::{
    domain::{
        aggregate::plugin::{NewPluginAsset, NewPluginVersion, PluginRegistryError},
        ports::plugin_package::{PackageReference, RegistrationEvidence},
        write_repo::plugin_registry::PluginRegistryRepository,
    },
    infrastructure::postgres_write::plugin_registry::PostgresPluginRegistry,
};
use sqlx::postgres::PgPoolOptions;

#[tokio::test]
#[ignore = "requires a disposable database at FLARE_TEST_PACKAGE_REGISTRY_DATABASE_URL"]
async fn registration_receipt_and_audit_share_the_version_transaction() {
    let url = std::env::var("FLARE_TEST_PACKAGE_REGISTRY_DATABASE_URL").unwrap();
    let schema = format!("pkg_{}", uuid::Uuid::new_v4().simple());
    let pool = PgPoolOptions::new()
        .max_connections(2)
        .after_connect({
            let schema = schema.clone();
            move |connection, _| {
                let statement = format!("SET search_path TO {schema}");
                Box::pin(async move {
                    sqlx::query(sqlx::AssertSqlSafe(statement.as_str()))
                        .execute(connection)
                        .await?;
                    Ok(())
                })
            }
        })
        .connect(&url)
        .await
        .unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
        .execute(&pool)
        .await
        .unwrap();
    let ddl = include_str!("../../initial/schema.sql");
    for marker in [
        "CREATE TABLE capability_audit_log (",
        "CREATE TABLE IF NOT EXISTS plugin_versions (",
        "CREATE TABLE command_idempotency (",
        "CREATE TABLE IF NOT EXISTS plugin_namespaces (",
        "CREATE TABLE IF NOT EXISTS plugin_version_assets (",
    ] {
        let statement = &ddl[ddl.find(marker).unwrap()..];
        sqlx::raw_sql(statement.split_once(';').unwrap().0)
            .execute(&pool)
            .await
            .unwrap();
    }

    let registry = PostgresPluginRegistry::new(Arc::new(pool.clone()));
    let version = NewPluginVersion {
        plugin_id: "sample".into(),
        plugin_version: "1.0.0".into(),
        display_name: "Sample".into(),
        publisher_id: "publisher".into(),
        manifest_json: "{}".into(),
        manifest_digest: format!("sha256:{}", "b".repeat(64)),
        key_id: "key".into(),
        signature: "signed".into(),
        kind: "im",
        readme: None,
        changelog: None,
        namespaces: vec!["plugin.sample".into()],
        assets: vec![NewPluginAsset {
            path: "assets/icon.png".into(),
            digest: format!("sha256:{}", "a".repeat(64)),
            media_type: "image/png",
            bytes: vec![1, 2, 3],
        }],
    };
    let reference = PackageReference::new("c".repeat(64), 3).unwrap();
    let evidence = RegistrationEvidence {
        operator: None,
        actor_kind: "staff",
        actor_id: "operator".into(),
        request_id: "req-1".into(),
        reason: "approved package".into(),
        idempotency_key: "attempt-1".into(),
    };

    sqlx::query("ALTER TABLE capability_audit_log ADD CHECK (action <> 'plugin_registry')")
        .execute(&pool)
        .await
        .unwrap();
    assert!(
        registry
            .register_version(&version, &reference, &evidence)
            .await
            .is_err()
    );
    let versions: i64 = sqlx::query_scalar("SELECT count(*) FROM plugin_versions")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(versions, 0);
    assert!(
        registry
            .package_registration_receipt(&reference, &evidence)
            .await
            .unwrap()
            .is_none()
    );
    sqlx::query(
        "ALTER TABLE capability_audit_log DROP CONSTRAINT capability_audit_log_action_check",
    )
    .execute(&pool)
    .await
    .unwrap();

    let first = registry
        .register_version(&version, &reference, &evidence)
        .await
        .unwrap();
    assert_eq!(first.created, Some(true));
    assert_eq!(
        registry
            .register_version(&version, &reference, &evidence)
            .await
            .unwrap(),
        first
    );
    assert_eq!(
        registry
            .package_registration_receipt(&reference, &evidence)
            .await
            .unwrap(),
        Some(first)
    );
    let changed = PackageReference::new("d".repeat(64), 3).unwrap();
    assert!(matches!(
        registry
            .package_registration_receipt(&changed, &evidence)
            .await,
        Err(PluginRegistryError::Conflict(_))
    ));
    let audited: i64 = sqlx::query_scalar("SELECT count(*) FROM capability_audit_log")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(audited, 1);
    sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
        .execute(&pool)
        .await
        .unwrap();
}
