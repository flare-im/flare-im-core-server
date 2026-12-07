//! Production gRPC receiver -> real isolated PG -> production runtime/key reader.
//! No full Core startup, Timescale/message path or socket-disconnect claim.
use ed25519_dalek::{
    SigningKey,
    pkcs8::{EncodePrivateKey, EncodePublicKey},
};
use flare_capability::application::handlers::command::app_projection::AppProjectionHandler;
use flare_capability::application::handlers::query::app_projection::AppProjectionQueryHandler;
use flare_capability::domain::read_repo::GatewayCredentialReader;
use flare_capability::infrastructure::postgres_read::gateway_credentials::PostgresGatewayCredentialReader;
use flare_capability::infrastructure::postgres_write::app_projection::PostgresAppProjectionRepository;
use flare_capability::interface::grpc::app_projection::AppProjectionGrpcServer;
use flare_im_core_protocol_grpc::control::{
    self, app_projection_service_client::AppProjectionServiceClient,
    app_projection_service_server::AppProjectionServiceServer,
};
use flare_im_core_service_kit::{
    app_runtime::{AppRuntimeSource, PgAppRuntimeSource},
    control_auth::{
        fixtures::{
            ISSUER as TEST_ISSUER, PROJECTION_SUBJECT as TEST_PROJECTOR, SCHEDULER_SUBJECT,
        },
        *,
    },
};
use futures_util::FutureExt;
use sqlx::{
    PgPool,
    postgres::{PgConnectOptions, PgPoolOptions},
};
use std::{sync::Arc, time::Duration};
use tonic::{Code, Request};
struct Server(tokio::task::JoinHandle<Result<(), tonic::transport::Error>>);
impl Drop for Server {
    fn drop(&mut self) {
        self.0.abort();
    }
}
fn request<T>(
    signer: &flare_im_server_runtime::TokenService,
    payload: T,
    app: &str,
    subject: &str,
) -> Request<T> {
    let token = signer
        .generate_with_ed25519(subject, Some(app), "control", CORE_PROJECTION_AUDIENCE)
        .expect("fixture control assertion");
    let mut r = Request::new(payload);
    r.metadata_mut().insert(
        "authorization",
        format!("Bearer {token}")
            .parse()
            .expect("bounded fixture metadata"),
    );
    r
}
fn runtime(app: &str, status: control::AppStatus, version: u64) -> control::AppProjectionUpsert {
    control::AppProjectionUpsert {
        tenant_id: "991".into(),
        app_id: app.into(),
        name: "Owned functional application".into(),
        status: status as i32,
        quota: None,
        settings_json: b"{}".to_vec(),
        version,
    }
}
async fn exercise(pool: &PgPool) -> anyhow::Result<()> {
    // Only the actual read-model CREATE blocks from the Core initial model: the three this
    // receiver writes, and the two GetVersions also reads (plugin and client policy projection
    // versions). Never execute its seed/Timescale sections.
    let ddl = include_str!("../../initial/schema.sql");
    for head in [
        "CREATE TABLE apps (",
        "CREATE TABLE app_client_policy (",
        "CREATE TABLE IF NOT EXISTS plugin_authorization_snapshots (",
    ] {
        let start = ddl.find(head).expect("own canonical projection table");
        let end = ddl[start..].find("\n);").expect("complete table block") + start + 3;
        sqlx::raw_sql(sqlx::AssertSqlSafe(&ddl[start..end]))
            .execute(pool)
            .await?;
    }
    let credentials_start = ddl
        .find("CREATE TABLE IF NOT EXISTS credential_projection_versions (")
        .unwrap();
    let credentials_end = ddl
        .find("CREATE TABLE IF NOT EXISTS application_token_version (")
        .unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(
        &ddl[credentials_start..credentials_end],
    ))
    .execute(pool)
    .await?;
    let key = SigningKey::from_bytes(&[83; 32]);
    let private = key.to_pkcs8_pem(Default::default())?;
    let public = key.verifying_key().to_public_key_pem(Default::default())?;
    let signer =
        flare_im_server_runtime::TokenService::from_ed25519_private_key(&private, TEST_ISSUER, 60)?;
    let repository = Arc::new(PostgresAppProjectionRepository::new(Arc::new(pool.clone())));
    let service = AppProjectionGrpcServer::new(
        Arc::new(AppProjectionHandler::new(Arc::clone(&repository))),
        Arc::new(AppProjectionQueryHandler::new(repository)),
        Some(flare_im_core_service_kit::control_auth::fixtures::verifier(
            &public,
        )?),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let incoming = Box::pin(futures_util::stream::unfold(
        listener,
        |listener| async move {
            let next = listener.accept().await.map(|p| p.0);
            Some((next, listener))
        },
    ));
    let _server = Server(tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(AppProjectionServiceServer::new(service))
            .serve_with_incoming(incoming),
    ));
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{address}"))?
        .connect_timeout(Duration::from_secs(2))
        .timeout(Duration::from_secs(3))
        .connect()
        .await?;
    let mut client = AppProjectionServiceClient::new(channel);
    assert_eq!(
        client
            .upsert_app(Request::new(runtime(
                "owned-a",
                control::AppStatus::Active,
                1
            )))
            .await
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );
    assert_eq!(
        client
            .upsert_app(request(
                &signer,
                runtime("owned-a", control::AppStatus::Active, 1),
                "owned-b",
                TEST_PROJECTOR
            ))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(
        client
            .upsert_app(request(
                &signer,
                runtime("owned-a", control::AppStatus::Active, 1),
                "owned-a",
                SCHEDULER_SUBJECT
            ))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    let source = PgAppRuntimeSource::new(pool.clone());
    assert!(
        source
            .load("owned-a")
            .await
            .map_err(|_| anyhow::anyhow!("runtime read unavailable"))?
            .is_none()
    );
    let first = client
        .upsert_app(request(
            &signer,
            runtime("owned-a", control::AppStatus::Active, 5),
            "owned-a",
            TEST_PROJECTOR,
        ))
        .await?
        .into_inner();
    assert!(first.accepted);
    assert_eq!(first.current_version, 5);
    assert!(
        source
            .load("owned-a")
            .await
            .map_err(|_| anyhow::anyhow!("runtime read unavailable"))?
            .unwrap()
            .status
            .admits_connections()
    );
    client
        .upsert_app(request(
            &signer,
            runtime("owned-b", control::AppStatus::Active, 7),
            "owned-b",
            TEST_PROJECTOR,
        ))
        .await?;
    let suspended = client
        .upsert_app(request(
            &signer,
            runtime("owned-a", control::AppStatus::Suspended, 6),
            "owned-a",
            TEST_PROJECTOR,
        ))
        .await?
        .into_inner();
    assert!(suspended.accepted);
    assert!(
        !source
            .load("owned-a")
            .await
            .map_err(|_| anyhow::anyhow!("runtime read unavailable"))?
            .unwrap()
            .status
            .admits_connections()
    );
    let late = client
        .upsert_app(request(
            &signer,
            runtime("owned-a", control::AppStatus::Active, 5),
            "owned-a",
            TEST_PROJECTOR,
        ))
        .await?
        .into_inner();
    assert!(!late.accepted);
    assert_eq!(late.current_version, 6);
    assert!(
        source
            .load("owned-b")
            .await
            .map_err(|_| anyhow::anyhow!("runtime read unavailable"))?
            .unwrap()
            .status
            .admits_connections()
    );
    let versions = client
        .get_versions(request(
            &signer,
            control::GetVersionsRequest {
                app_ids: vec!["owned-a".into(), "owned-b".into()],
            },
            "*",
            TEST_PROJECTOR,
        ))
        .await?
        .into_inner()
        .versions;
    assert_eq!(versions["owned-a"].app_version, 6);
    assert_eq!(versions["owned-b"].app_version, 7);
    // Real receiver and credential reader, including app-scoped empty revocation
    // watermarks. Hash-only fixture records; never issue or print a user secret.
    let snapshot = |app: &str, version, key_id: &str| control::CredentialsProjectionUpsert {
        app_id: app.into(),
        version,
        keys: vec![control::CredentialKey {
            key_id: key_id.into(),
            service_account_id: "account".into(),
            mode: 1,
            hash: vec![3; 32],
            pepper_fingerprint: vec![4; 32],
            scopes: vec!["platform.users.read".into()],
            expires_at_ms: 0,
            ip_allow: vec![],
            revoked: false,
            service_account_enabled: true,
        }],
    };
    let a = snapshot("owned-a", 9, "AAAAAAAAAAAA");
    client
        .upsert_credentials(request(&signer, a.clone(), "owned-a", TEST_PROJECTOR))
        .await?;
    client
        .upsert_credentials(request(
            &signer,
            snapshot("owned-b", 8, "BBBBBBBBBBBB"),
            "owned-b",
            TEST_PROJECTOR,
        ))
        .await?;
    let reader = PostgresGatewayCredentialReader(Arc::new(pool.clone()));
    let page = reader.page(None, "").await?;
    assert_eq!(page.keys.len(), 1);
    assert_eq!(page.keys[0].0, "owned-b");
    assert_eq!(page.keys[0].1.key_id, "BBBBBBBBBBBB");
    client
        .upsert_app(request(
            &signer,
            runtime("owned-a", control::AppStatus::Active, 8),
            "owned-a",
            TEST_PROJECTOR,
        ))
        .await?;
    let active = reader.page(None, "").await?;
    assert!(active.version > page.version);
    assert_eq!(active.keys.len(), 2);
    assert_eq!(active.keys[0].1.key_id, "AAAAAAAAAAAA");
    let cleared = client
        .upsert_credentials(request(
            &signer,
            control::CredentialsProjectionUpsert {
                app_id: "owned-a".into(),
                version: 10,
                keys: vec![],
            },
            "owned-a",
            TEST_PROJECTOR,
        ))
        .await?
        .into_inner();
    assert!(cleared.accepted);
    assert_eq!(cleared.current_version, 10);
    let revoked = reader.page(None, "").await?;
    assert!(revoked.version > active.version);
    assert_eq!(revoked.keys.len(), 1);
    assert_eq!(revoked.keys[0].1.key_id, "BBBBBBBBBBBB");
    let stale = client
        .upsert_credentials(request(&signer, a, "owned-a", TEST_PROJECTOR))
        .await?
        .into_inner();
    assert!(!stale.accepted);
    assert_eq!(stale.current_version, 10);
    let after_replay = reader.page(None, "").await?;
    assert_eq!(after_replay.version, revoked.version);
    assert_eq!(after_replay.keys.len(), 1);
    assert_eq!(after_replay.keys[0].1.key_id, "BBBBBBBBBBBB");
    Ok(())
}
#[tokio::test]
#[ignore = "requires explicitly owned loopback PG admin, creates only nonce DB"]
async fn production_receiver_and_readers_on_owned_pg() {
    let options: PgConnectOptions = std::env::var("FLARE_CORE_FUNCTIONAL_PG_ADMIN_URL")
        .expect("owned fixture URL")
        .parse()
        .expect("fixture options");
    assert_eq!(options.get_host(), "127.0.0.1");
    assert_eq!(options.get_port(), 19886);
    assert_eq!(options.get_username(), "r4route_admin");
    let admin = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(options.clone())
        .await
        .expect("owned admin");
    let name = format!("flare_receiver_{}", uuid::Uuid::new_v4().simple());
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
        .execute(&admin)
        .await
        .expect("create own nonce DB");
    let pool = PgPoolOptions::new()
        .max_connections(4)
        .connect_with(options.database(&name))
        .await
        .expect("own nonce connection");
    let result = std::panic::AssertUnwindSafe(exercise(&pool))
        .catch_unwind()
        .await;
    pool.close().await;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP DATABASE {name} WITH (FORCE)"
    )))
    .execute(&admin)
    .await
    .expect("drop own nonce DB");
    admin.close().await;
    match result {
        Ok(Ok(())) => {}
        Ok(Err(_)) => panic!("owned receiver functional check failed; no secret diagnostic"),
        Err(p) => std::panic::resume_unwind(p),
    }
}
