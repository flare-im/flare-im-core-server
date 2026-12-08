//! A pool's runner claims a released deployment, reports where it serves, and drains it once the
//! platform stops it. Needs a database made by `flare-core-initialize`; only random ids are written.
use std::sync::Arc;

use base64::{Engine, engine::general_purpose::STANDARD};
use flare_capability::{
    domain::{
        aggregate::plugin::{
            DeploymentDesired, DeploymentFilter, DeploymentPhase, DeploymentRegistration,
            DeploymentReport, NewPluginVersion, PluginRegistryError, RunnerIdentity,
        },
        ports::plugin_package::{PackageReference, RegistrationEvidence},
        write_repo::plugin_registry::PluginRegistryRepository,
    },
    infrastructure::{
        postgres_read::plugin_runtime_keys, postgres_write::plugin_registry::PostgresPluginRegistry,
    },
};
use flare_im_core_capability_core::plugin::runtime::digest_bytes;
use sqlx::postgres::PgPoolOptions;

#[tokio::test]
#[ignore = "requires FLARE_CORE_APP_TEST_DATABASE_URL pointing at a database initialised with initial/schema.sql"]
async fn a_pool_runner_claims_reports_and_drains_its_deployments() {
    let url = std::env::var("FLARE_CORE_APP_TEST_DATABASE_URL").unwrap();
    let pool = PgPoolOptions::new()
        .max_connections(2)
        .connect(&url)
        .await
        .unwrap();
    let registry = PostgresPluginRegistry::new(Arc::new(pool.clone()));
    let tag = uuid::Uuid::new_v4().simple().to_string();
    let plugin_id = format!("runner-pg-{}", &tag[..12]);
    let pool_name = format!("pg-{}", &tag[..12]);
    let deployment_id = format!("dep-{}", &tag[..12]);

    // The smoke release, renamed so its plugin and namespace are this run's own.
    let manifest_json = include_str!("../../scripts/smoke_plugin_lifecycle.manifest.json")
        .replace("flare-smoke-echo", &plugin_id)
        .replace("example.echo", &format!("rpg{}.echo", &tag[..12]));
    let manifest_digest = digest_bytes(manifest_json.as_bytes());
    let package = format!("{tag}{}", uuid::Uuid::new_v4().simple());
    registry
        .register_version(
            &NewPluginVersion {
                plugin_id: plugin_id.clone(),
                plugin_version: "0.1.0".into(),
                display_name: "Runner".into(),
                publisher_id: "flare-examples".into(),
                manifest_json,
                manifest_digest,
                key_id: "key".into(),
                signature: "signed".into(),
                kind: "im",
                readme: None,
                changelog: None,
                namespaces: vec![format!("rpg{}.echo", &tag[..12])],
                assets: vec![],
            },
            &PackageReference::new(package.clone(), 3).unwrap(),
            &RegistrationEvidence {
                operator: None,
                actor_kind: "staff",
                actor_id: "operator".into(),
                request_id: format!("req-{tag}"),
                reason: "runner test".into(),
                idempotency_key: format!("attempt-{tag}"),
            },
        )
        .await
        .unwrap();

    let placement = |pool: &str| DeploymentRegistration {
        deployment_id: deployment_id.clone(),
        plugin_id: plugin_id.clone(),
        plugin_version: "0.1.0".into(),
        pool: pool.into(),
    };
    let placed = registry
        .register_deployment(&placement(&pool_name))
        .await
        .unwrap();
    assert_eq!(placed.phase, DeploymentPhase::Pending);
    assert_eq!(placed.grpc_authority, None);
    assert_eq!(
        registry
            .register_deployment(&placement(&pool_name))
            .await
            .unwrap(),
        placed
    );
    assert!(matches!(
        registry.register_deployment(&placement("other")).await,
        Err(PluginRegistryError::Conflict(_))
    ));
    let routable = || async {
        registry
            .runtime_deployments(&DeploymentFilter {
                deployment_id: Some(deployment_id.clone()),
                ..Default::default()
            })
            .await
            .unwrap()
    };
    assert!(routable().await.is_empty(), "no address yet");

    let first = RunnerIdentity::from_subject(&format!("runner:{pool_name}:a")).unwrap();
    let second = RunnerIdentity::from_subject(&format!("runner:{pool_name}:b")).unwrap();
    let held = registry
        .runner_deployments(&first, None, 100)
        .await
        .unwrap();
    assert_eq!(held.len(), 1);
    assert_eq!(held[0].1, package);
    assert!(
        registry
            .runner_deployments(&second, None, 100)
            .await
            .unwrap()
            .is_empty(),
        "a claimed deployment stays with its runner"
    );

    let key = STANDARD.encode([9u8; 32]);
    let running = DeploymentReport {
        deployment_id: deployment_id.clone(),
        phase: DeploymentPhase::Running,
        grpc_authority: Some("http://flare-plugin-relay:17901".into()),
        runtime_public_key: Some(key.clone()),
        failure: None,
    };
    assert!(matches!(
        registry.report_deployment(&second, &running).await,
        Err(PluginRegistryError::Denied(_))
    ));
    registry.report_deployment(&first, &running).await.unwrap();
    let served = routable().await;
    assert_eq!(
        served[0].grpc_authority.as_deref(),
        Some("http://flare-plugin-relay:17901")
    );
    assert!(
        plugin_runtime_keys::as_json(&pool)
            .await
            .unwrap()
            .contains(&deployment_id)
    );

    let stopped = registry.stop_deployment(&deployment_id).await.unwrap();
    assert_eq!(stopped.desired, DeploymentDesired::Stopped);
    assert!(routable().await.is_empty(), "Core stops routing at once");
    assert_eq!(
        registry
            .runner_deployments(&first, None, 100)
            .await
            .unwrap()
            .len(),
        1,
        "the runner still sees it, to drain it"
    );
    let drained = registry
        .report_deployment(
            &first,
            &DeploymentReport {
                deployment_id: deployment_id.clone(),
                phase: DeploymentPhase::Stopped,
                grpc_authority: None,
                runtime_public_key: None,
                failure: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(drained.runtime_public_key, None);
    assert!(
        registry
            .runner_deployments(&first, None, 100)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        !plugin_runtime_keys::as_json(&pool)
            .await
            .unwrap()
            .contains(&deployment_id),
        "a stopped deployment's key signs nothing more"
    );
}
