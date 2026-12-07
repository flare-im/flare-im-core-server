//! Production Media gRPC + owned fresh PG + real local filesystem. Not S3, Gateway HTTP,
//! broker delivery or container acceptance. Fixture rows are not an upload-flow proof.
use std::collections::HashMap;
use std::str::FromStr;
use std::sync::Arc;

use chrono::Utc;
use flare_im_server_runtime::error::{ErrorCode, Result};
use serde_json::Value;
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;

use super::{MediaGrpcHandler, authenticated_media_service};
use crate::domain::write_repo::MediaMetadataStore;
use crate::domain::{MediaAssetStatus, MediaFileMetadata, STORAGE_PATH_METADATA_KEY};
use crate::infrastructure::postgres_write::*;
use crate::{
    application::handlers::{
        MediaCommandHandler, MediaQueryHandler, command::media_service::MediaService,
    },
    domain::{
        MEDIA_LIFECYCLE_SCOPE_METADATA_KEY, MESSAGE_MEDIA_LIFECYCLE_SCOPE, MediaDomainConfig,
        ports::MediaLocalStore,
    },
    infrastructure::adapters::local_store_filesystem::FilesystemMediaStore,
};
use ed25519_dalek::{
    SigningKey,
    pkcs8::{EncodePrivateKey, EncodePublicKey},
};
use flare_im_core_protocol_grpc::media::{
    AdminCleanupAssetsRequest,
    media_inventory_admin_service_client::MediaInventoryAdminServiceClient,
    media_service_client::MediaServiceClient,
};
use flare_im_core_service_kit::audit_effects::durable::StaffAudit;
use flare_im_server_runtime::{
    SignedActorType, SignedContextIdentity, SignedContextSigner, SignedContextVerifier,
    context::{Context, Ctx},
};
use sqlx::postgres::PgConnectOptions;
use std::{future::Future, path::PathBuf, time::Duration};
use tonic::transport::Channel;
use tonic::{Code, Request};

#[path = "admin_upload_pg_tests.rs"]
mod admin_upload_pg_tests;

fn keys() -> (SignedContextSigner, SignedContextVerifier) {
    let key = SigningKey::from_bytes(&[93; 32]);
    let private = key.to_pkcs8_pem(Default::default()).unwrap();
    let public = key
        .verifying_key()
        .to_public_key_pem(Default::default())
        .unwrap();
    let mut keys = flare_im_server_runtime::KeySet::single(&public).unwrap();
    keys.insert(flare_im_server_runtime::auth::kid::ADMIN_GATEWAY, &public)
        .unwrap();
    (
        SignedContextSigner::from_private_key(&private).unwrap(),
        SignedContextVerifier::from_key_set(keys),
    )
}

fn request(app: &str, permission: &str, dry_run: bool) -> Request<AdminCleanupAssetsRequest> {
    let mut request = signed(
        AdminCleanupAssetsRequest {
            limit: Some(10),
            dry_run: Some(dry_run),
        },
        app,
        SignedActorType::Staff,
        "employee",
        permission,
    );
    request
        .metadata_mut()
        .insert("x-app-id", "spoofed-other-app".parse().unwrap());
    request
        .metadata_mut()
        .insert("x-user-id", "spoofed-owner".parse().unwrap());
    request
}

struct Files(PathBuf);
impl Drop for Files {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
struct Running(tokio::task::JoinHandle<()>);
impl Drop for Running {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn database<F, Fut>(work: F)
where
    F: FnOnce(Arc<PgPool>, PathBuf) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    let url = std::env::var("FLARE_CORE_FUNCTIONAL_PG_ADMIN_URL")
        .expect("explicit owned-test PG required");
    let admin = PgPool::connect(&url)
        .await
        .expect("owned-test PG connection");
    let name = format!("flare_media_audit_test_{}", uuid::Uuid::new_v4().simple());
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
        .execute(&admin)
        .await
        .unwrap();
    let options = PgConnectOptions::from_str(&url).unwrap().database(&name);
    let pool = Arc::new(
        PgPoolOptions::new()
            .max_connections(8)
            .connect_with(options)
            .await
            .unwrap(),
    );
    let root = std::env::temp_dir().join(format!("flare-media-source-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&root).unwrap();
    let files = Files(root.clone());
    let run = pool.clone();
    let outcome = tokio::spawn(async move {
        // Assemble only the target Media schema in the new fixture; never alter a runtime DB.
        let schema = include_str!("../../../../initial/schema.sql");
        for (start, end) in [
            (
                "CREATE TABLE media_assets (",
                "CREATE TABLE ack_archive_records (",
            ),
            (
                "CREATE TABLE core_audit_outbox (",
                "-- Durable physical-target command journal.",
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
        work(run, root).await;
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
    drop(files);
    if let Err(error) = outcome {
        std::panic::resume_unwind(error.into_panic());
    }
}
async fn seed(
    store: &PostgresMetadataStore,
    root: &std::path::Path,
    app: &str,
    id: &str,
    seconds: i64,
) {
    let path = format!("{app}/{id}");
    tokio::fs::create_dir_all(root.join(app)).await.unwrap();
    tokio::fs::write(root.join(&path), b"owned fixture bytes")
        .await
        .unwrap();
    store
        .save_metadata(
            &Context::root().with_app_id(app),
            &MediaFileMetadata {
                owner_id: Some("user".into()),
                file_id: id.into(),
                file_name: "private-file-name".into(),
                mime_type: "text/plain".into(),
                file_size: 19,
                status: MediaAssetStatus::Pending,
                grace_expires_at: Some(Utc::now() - chrono::Duration::seconds(seconds)),
                metadata: HashMap::from([
                    (
                        MEDIA_LIFECYCLE_SCOPE_METADATA_KEY.into(),
                        MESSAGE_MEDIA_LIFECYCLE_SCOPE.into(),
                    ),
                    (STORAGE_PATH_METADATA_KEY.into(), path),
                ]),
                ..Default::default()
            },
        )
        .await
        .unwrap();
}
async fn effects(pool: &PgPool) -> Vec<Value> {
    sqlx::query_scalar::<_, String>(
        "SELECT payload::text FROM core_audit_outbox ORDER BY payload->>'aggregate_id'",
    )
    .fetch_all(pool)
    .await
    .unwrap()
    .into_iter()
    .map(|value| serde_json::from_str(&value).unwrap())
    .collect()
}
async fn present(store: &PostgresMetadataStore, app: &str, id: &str) -> bool {
    store
        .load_metadata(&Context::root().with_app_id(app), id)
        .await
        .unwrap()
        .is_some()
}

#[tokio::test]
#[ignore = "requires explicit owned-test FLARE_CORE_FUNCTIONAL_PG_ADMIN_URL"]
async fn signed_media_cleanup_commits_each_source_effect_and_failures_preserve_retryable_facts() {
    database(check_cleanup).await;
}

async fn check_cleanup(pool: Arc<PgPool>, root: PathBuf) {
    let store = Arc::new(PostgresMetadataStore::from_pool(pool.clone()));
    let local = Arc::new(FilesystemMediaStore::new(&root, None).unwrap());
    let service = Arc::new(MediaService::new(
        None,
        Some(store.clone()),
        Some(store.clone()),
        None,
        None,
        Some(local.clone()),
        MediaDomainConfig::new(3600, None, 60, root.join("chunks"), 3600, 1024),
    ));
    let handler = MediaGrpcHandler::new(
        Arc::new(MediaCommandHandler::new(
            service.clone(),
            Arc::new(crate::infrastructure::adapters::media_processor_ffmpeg::MediaProcessor),
        )),
        Arc::new(MediaQueryHandler::new(service)),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (shutdown, stopped) = tokio::sync::oneshot::channel::<()>();
    let running = Running(tokio::spawn(async move {
        let verifier = keys().1;
        let inventory = crate::interface::grpc::authenticated_inventory_service(
            handler.clone(),
            verifier.clone(),
        )
        .unwrap();
        tonic::transport::Server::builder()
            .add_service(inventory)
            .add_service(authenticated_media_service(handler, verifier))
            .serve_with_incoming_shutdown(
                tonic::transport::server::TcpIncoming::from(listener),
                async {
                    let _ = stopped.await;
                },
            )
            .await
            .unwrap();
    }));
    let channel = Channel::from_shared(format!("http://{address}"))
        .unwrap()
        .connect()
        .await
        .unwrap();
    let mut client = MediaInventoryAdminServiceClient::new(channel);
    seed(&store, &root, "app-a", "first", 100).await;
    seed(&store, &root, "app-b", "sibling", 100).await;
    let before = effects(&pool).await;
    assert!(before.is_empty());

    // Direct Media callers cannot turn preview/read permissions into a destructive write.
    assert_eq!(
        client
            .cleanup_assets(request("app-a", "core:medias:write", true))
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    assert_eq!(
        client
            .cleanup_assets(request("app-a", "core:medias:read", false))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert!(present(&store, "app-a", "first").await && root.join("app-a/first").exists());
    assert!(effects(&pool).await.is_empty());

    sqlx::raw_sql("CREATE FUNCTION reject_audit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'owned audit fault'; END $$; CREATE TRIGGER reject_audit BEFORE INSERT ON core_audit_outbox FOR EACH ROW EXECUTE FUNCTION reject_audit()")
            .execute(&*pool).await.unwrap();
    let rejected = client
        .cleanup_assets(request("app-a", "core:medias:write", false))
        .await
        .unwrap_err();
    assert!(!rejected.message().contains("owned audit fault"));
    assert!(
        present(&store, "app-a", "first").await && root.join("app-a/first").exists(),
        "audit failure occurs before external deletion"
    );
    assert!(effects(&pool).await.is_empty());
    sqlx::raw_sql("DROP TRIGGER reject_audit ON core_audit_outbox; DROP FUNCTION reject_audit()")
        .execute(&*pool)
        .await
        .unwrap();

    // Cancel/dropped owner claim has neither a metadata deletion nor an audit commit.
    let carrier = request("app-a", "core:medias:write", false);
    let verified = flare_im_core_service_kit::staff_context::verify_staff_metadata(
        carrier.metadata(),
        &keys().1,
        "core:medias:write",
    )
    .unwrap();
    let ctx: Ctx = verified.ctx;
    let claim = store
        .claim_orphaned_asset(&ctx, "first", Utc::now())
        .staff_audit(&ctx, "flare-media")
        .await
        .unwrap()
        .unwrap();
    drop(claim);
    tokio::time::timeout(
        Duration::from_secs(1),
        sqlx::query(
            "SELECT file_id FROM media_assets WHERE app_id='app-a' AND file_id='first' FOR UPDATE",
        )
        .fetch_one(&*pool),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(effects(&pool).await.is_empty());

    let response = client
        .cleanup_assets(request("app-a", "core:medias:write", false))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(response.file_ids, ["first"]);
    assert!(!present(&store, "app-a", "first").await && !root.join("app-a/first").exists());
    assert!(present(&store, "app-b", "sibling").await && root.join("app-b/sibling").exists());
    assert!(
        client
            .cleanup_assets(request("app-a", "core:medias:write", false))
            .await
            .unwrap()
            .get_ref()
            .file_ids
            .is_empty()
    );
    assert_eq!(effects(&pool).await.len(), 1);

    // First asset commits, then a real filesystem error: preserve the first effect,
    // roll back the failing claim, and retry just the remaining asset.
    seed(&store, &root, "app-a", "next", 400).await;
    seed(&store, &root, "app-a", "blocked", 200).await;
    tokio::fs::remove_file(root.join("app-a/blocked"))
        .await
        .unwrap();
    tokio::fs::create_dir(root.join("app-a/blocked"))
        .await
        .unwrap();
    assert!(
        client
            .cleanup_assets(request("app-a", "core:medias:write", false))
            .await
            .is_err()
    );
    assert!(!present(&store, "app-a", "next").await && !root.join("app-a/next").exists());
    assert!(present(&store, "app-a", "blocked").await && root.join("app-a/blocked").is_dir());
    assert_eq!(effects(&pool).await.len(), 2);
    tokio::fs::remove_dir(root.join("app-a/blocked"))
        .await
        .unwrap();
    tokio::fs::write(root.join("app-a/blocked"), b"retry")
        .await
        .unwrap();
    assert_eq!(
        client
            .cleanup_assets(request("app-a", "core:medias:write", false))
            .await
            .unwrap()
            .get_ref()
            .file_ids,
        ["blocked"]
    );
    let rows = effects(&pool).await;
    assert_eq!(rows.len(), 3);
    for row in rows {
        assert_eq!(row["actor_type"], "staff");
        assert_eq!(row["actor_id"], "employee");
        assert_eq!(row["request_id"], "signed-media-request");
        assert_eq!(row["permission"], "core:medias:write");
        assert_eq!(row["scope"], "app-a");
        assert_eq!(row["source"], "flare-media");
        assert_eq!(row["aggregate"], "media_asset_metadata");
        assert_eq!(row["action"], "reclaim");
        assert_eq!(row["outcome"], "committed");
        for field in [
            "file_name",
            "storage_path",
            "metadata",
            "headers",
            "token",
            "body",
        ] {
            assert!(row.get(field).is_none());
        }
    }
    assert!(local.open("app-b/sibling").await.is_ok());
    drop(client);
    let _ = shutdown.send(());
    // The test owns this server; never leave a listener on success or unwind.
    drop(running);
}

fn signed<T>(
    payload: T,
    app: &str,
    actor: SignedActorType,
    id: &str,
    permission: &str,
) -> Request<T> {
    let mut signer = keys().0;
    let identity = SignedContextIdentity::new(actor, id, app, "signed-media-request");
    let identity = if actor == SignedActorType::Staff {
        signer = signer
            .with_kid(flare_im_server_runtime::auth::kid::ADMIN_GATEWAY)
            .unwrap();
        identity
            .with_staff_grant(None, Some(permission.into()), 1)
            .with_reason("media audit test")
    } else {
        identity
    };
    let mut r = Request::new(payload);
    flare_im_server_runtime::set_signed_context_token(&mut r, &signer.sign(&identity).unwrap())
        .unwrap();
    r.metadata_mut().insert(
        "idempotency-key",
        uuid::Uuid::new_v4().to_string().parse().unwrap(),
    );
    r
}

#[tokio::test]
#[ignore = "requires explicit owned-test FLARE_CORE_FUNCTIONAL_PG_ADMIN_URL"]
async fn application_media_ownership_and_source_audit_commit_atomically() {
    database(|pool, _root| async move {
        use crate::domain::{MediaOwnerKind, MediaPurpose};
        let store = PostgresMetadataStore::from_pool(pool.clone());
        let carrier = request("app-a", "core:medias:write", false);
        let verified = flare_im_core_service_kit::staff_context::verify_staff_metadata(carrier.metadata(), &keys().1, "core:medias:write").unwrap();
        let ctx = verified.ctx;
        let mut asset = MediaFileMetadata { file_id: "application-avatar".into(), owner_id: Some("app-a".into()), owner_kind: MediaOwnerKind::Application, purpose: MediaPurpose::Avatar, mime_type: "image/png".into(), file_size: 123, ..Default::default() };
        store.save_metadata(&ctx, &asset).staff_audit(&ctx, "flare-media").await.unwrap();
        let saved = store.load_metadata(&ctx, &asset.file_id).await.unwrap().unwrap();
        assert_eq!(saved.owner_kind, MediaOwnerKind::Application);
        assert_eq!(saved.owner_id.as_deref(), Some("app-a"));
        assert_eq!(saved.purpose, MediaPurpose::Avatar);
        assert!(store.load_metadata(&Context::root().with_app_id("app-b"), &asset.file_id).await.unwrap().is_none());
        assert_eq!(effects(&pool).await.len(), 1);
        // A failed audit tail rolls back the metadata INSERT in the same transaction.
        sqlx::query("ALTER TABLE core_audit_outbox ADD CONSTRAINT reject_image_audit CHECK (false) NOT VALID").execute(&*pool).await.unwrap();
        asset.file_id = "must-rollback".into();
        assert!(store.save_metadata(&ctx, &asset).staff_audit(&ctx, "flare-media").await.is_err());
        assert!(store.load_metadata(&ctx, &asset.file_id).await.unwrap().is_none());
        assert_eq!(effects(&pool).await.len(), 1);
        sqlx::query("ALTER TABLE core_audit_outbox DROP CONSTRAINT reject_image_audit").execute(&*pool).await.unwrap();
        // Database ownership prevents an application asset being assigned to another app.
        asset.owner_id = Some("app-b".into());
        assert!(store.save_metadata(&ctx, &asset).staff_audit(&ctx, "flare-media").await.is_err());
        assert!(store.load_metadata(&ctx, &asset.file_id).await.unwrap().is_none());
    }).await;
}

#[tokio::test]
#[ignore = "requires explicit owned-test FLARE_CORE_FUNCTIONAL_PG_ADMIN_URL"]
async fn acl_replacement_is_atomic_revokes_actual_reads_and_inventory_is_app_scoped() {
    database(check_acl).await;
}

async fn check_acl(pool: Arc<PgPool>, root: PathBuf) {
    use flare_im_core_protocol_grpc::media::{
        AccessControlEntry, DeleteFileRequest, ListReferencesRequest, ListRegisteredMediaRequest,
        SetObjectAclRequest,
    };
    let store = Arc::new(PostgresMetadataStore::from_pool(pool.clone()));
    let local = Arc::new(FilesystemMediaStore::new(&root, None).unwrap());
    let service = Arc::new(MediaService::new(
        None,
        Some(store.clone()),
        Some(store.clone()),
        None,
        None,
        Some(local),
        MediaDomainConfig::new(3600, None, 60, root.join("chunks"), 3600, 1024),
    ));
    let handler = MediaGrpcHandler::new(
        Arc::new(MediaCommandHandler::new(
            service.clone(),
            Arc::new(crate::infrastructure::adapters::media_processor_ffmpeg::MediaProcessor),
        )),
        Arc::new(MediaQueryHandler::new(service)),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let running = Running(tokio::spawn(async move {
        let verifier = keys().1;
        let inventory = crate::interface::grpc::authenticated_inventory_service(
            handler.clone(),
            verifier.clone(),
        )
        .unwrap();
        tonic::transport::Server::builder()
            .add_service(inventory)
            .add_service(authenticated_media_service(handler, verifier))
            .serve_with_incoming(tonic::transport::server::TcpIncoming::from(listener))
            .await
            .unwrap();
    }));
    let mut client = MediaServiceClient::connect(format!("http://{address}"))
        .await
        .unwrap();
    let mut admin = MediaInventoryAdminServiceClient::connect(format!("http://{address}"))
        .await
        .unwrap();
    for (app, id) in [("app-a", "first"), ("app-a", "last"), ("app-b", "first")] {
        seed(&store, &root, app, id, 100).await;
    }
    let read = || {
        signed(
            ListReferencesRequest {
                file_id: "first".into(),
                ..Default::default()
            },
            "app-a",
            SignedActorType::User,
            "reader",
            "",
        )
    };
    let grants = |entries: Vec<AccessControlEntry>| {
        signed(
            SetObjectAclRequest {
                file_id: "first".into(),
                entries,
            },
            "app-a",
            SignedActorType::Staff,
            "employee",
            "core:medias:write",
        )
    };
    let entry = || AccessControlEntry {
        principal: "user:reader".into(),
        permissions: vec!["read".into()],
    };
    assert_eq!(
        client.list_references(read()).await.unwrap_err().code(),
        Code::PermissionDenied
    );
    let keyed_grants = |entries| {
        let mut request = grants(entries);
        request
            .metadata_mut()
            .insert("idempotency-key", "grant-reader".parse().unwrap());
        request
    };
    admin
        .replace_object_acl(keyed_grants(vec![entry()]))
        .await
        .unwrap();
    admin
        .replace_object_acl(keyed_grants(vec![entry()]))
        .await
        .unwrap();
    assert!(
        client
            .list_references(read())
            .await
            .unwrap()
            .get_ref()
            .success
    );
    assert_eq!(
        admin
            .replace_object_acl(keyed_grants(vec![]))
            .await
            .unwrap_err()
            .code(),
        Code::AlreadyExists
    );
    assert_eq!(
        client
            .delete_file(signed(
                DeleteFileRequest {
                    file_id: "first".into(),
                    ..Default::default()
                },
                "app-a",
                SignedActorType::User,
                "reader",
                ""
            ))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    admin
        .replace_object_acl(grants(vec![entry()]))
        .await
        .unwrap();
    assert_eq!(
        effects(&pool).await.len(),
        1,
        "unchanged replacement does not duplicate evidence"
    );
    admin.replace_object_acl(grants(vec![])).await.unwrap();
    assert_eq!(
        client.list_references(read()).await.unwrap_err().code(),
        Code::PermissionDenied
    );
    assert_eq!(effects(&pool).await.len(), 2);
    sqlx::raw_sql("CREATE FUNCTION reject_audit() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'owned audit fault'; END $$; CREATE TRIGGER reject_audit BEFORE INSERT ON core_audit_outbox FOR EACH ROW EXECUTE FUNCTION reject_audit()").execute(&*pool).await.unwrap();
    assert!(
        admin
            .replace_object_acl(grants(vec![entry()]))
            .await
            .is_err()
    );
    assert_eq!(
        client.list_references(read()).await.unwrap_err().code(),
        Code::PermissionDenied
    );
    assert_eq!(effects(&pool).await.len(), 2);
    sqlx::raw_sql("DROP TRIGGER reject_audit ON core_audit_outbox; DROP FUNCTION reject_audit()")
        .execute(&*pool)
        .await
        .unwrap();
    for permissions in [vec!["write".into()], vec!["read".into(), "delete".into()]] {
        assert_eq!(
            admin
                .replace_object_acl(grants(vec![AccessControlEntry {
                    principal: "user:reader".into(),
                    permissions
                }]))
                .await
                .unwrap_err()
                .code(),
            Code::InvalidArgument
        );
    }
    assert!(
        admin
            .replace_object_acl(signed(
                SetObjectAclRequest {
                    file_id: "last".into(),
                    entries: vec![entry()]
                },
                "app-b",
                SignedActorType::Staff,
                "employee",
                "core:medias:write"
            ))
            .await
            .is_err()
    );
    let page = |cursor: &str| {
        signed(
            ListRegisteredMediaRequest {
                bucket: "media".into(),
                cursor: cursor.into(),
                limit: Some(1),
                ..Default::default()
            },
            "app-a",
            SignedActorType::Staff,
            "employee",
            "core:medias:read",
        )
    };
    let first = admin
        .list_registered_assets(page(""))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(first.files.len(), 1);
    assert_eq!(first.files[0].file_id, "first");
    assert_eq!(first.has_more, Some(true));
    let last = admin
        .list_registered_assets(page(&first.next_cursor))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(last.files.len(), 1);
    assert_eq!(last.files[0].file_id, "last");
    assert_eq!(last.has_more, Some(false));
    let mut wrong = page("");
    wrong.get_mut().bucket = "foreign-bucket".into();
    assert_eq!(
        admin
            .list_registered_assets(wrong)
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    let mut prefix = page("");
    prefix.get_mut().prefix = "../app-b".into();
    assert_eq!(
        admin
            .list_registered_assets(prefix)
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    for row in effects(&pool).await {
        assert_eq!(row["aggregate"], "media_read_grants");
        assert_eq!(row["scope"], "app-a");
        assert_eq!(row["actor_type"], "staff");
    }
    drop(client);
    drop(running);
}
