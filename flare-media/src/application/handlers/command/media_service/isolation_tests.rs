//! Deterministic domain regression: real upload/read/session/cleanup orchestration,
//! in-memory ports. PostgreSQL/S3 and HTTP end-to-end gates remain separate.
use super::*;
use crate::domain::aggregate::require_app;
use crate::domain::ports::{MediaLocalStore, UploadSessionStore};
use crate::domain::write_repo::{MediaMetadataStore, OrphanAssetClaim};
use std::sync::{Arc, Mutex};

type MetadataMap = Arc<Mutex<HashMap<(String, String), MediaFileMetadata>>>;

type TestReceiptKey = (String, String, &'static str, String);
type TestReceipts = HashMap<TestReceiptKey, ([u8; 32], Vec<u8>)>;

#[derive(Default)]
pub(crate) struct Metadata(pub(crate) MetadataMap, Mutex<TestReceipts>);

fn receipt_key(command: &crate::domain::StaffMediaCommand) -> TestReceiptKey {
    (
        command.scope.clone(),
        command.actor.clone(),
        command.operation,
        command.key.clone(),
    )
}

/// In-memory claim: the entry is removed at claim time and restored unless committed.
struct MemoryClaim {
    map: MetadataMap,
    key: (String, String),
    asset: Option<MediaFileMetadata>,
}

#[async_trait::async_trait]
impl OrphanAssetClaim for MemoryClaim {
    fn asset(&self) -> &MediaFileMetadata {
        self.asset
            .as_ref()
            .expect("claim holds its asset until commit")
    }
    async fn commit(mut self: Box<Self>) -> Result<()> {
        self.asset = None;
        Ok(())
    }
}

impl Drop for MemoryClaim {
    fn drop(&mut self) {
        if let Some(asset) = self.asset.take() {
            self.map.lock().unwrap().insert(self.key.clone(), asset);
        }
    }
}

#[async_trait::async_trait]
impl MediaMetadataStore for Metadata {
    async fn staff_command_plan(
        &self,
        command: &crate::domain::StaffMediaCommand,
        plan: Vec<u8>,
    ) -> Result<Vec<u8>> {
        let mut receipts = self.1.lock().unwrap();
        let entry = receipts
            .entry(receipt_key(command))
            .or_insert((command.fingerprint, plan));
        if entry.0 != command.fingerprint {
            return Err(super::staff_commands::staff_command_conflict());
        }
        Ok(entry.1.clone())
    }

    async fn staff_command_receipt(
        &self,
        command: &crate::domain::StaffMediaCommand,
    ) -> Result<Option<Vec<u8>>> {
        let receipts = self.1.lock().unwrap();
        match receipts.get(&receipt_key(command)) {
            Some((fingerprint, _)) if *fingerprint != command.fingerprint => {
                Err(super::staff_commands::staff_command_conflict())
            }
            Some((_, bytes)) => Ok(Some(bytes.clone())),
            None => Ok(None),
        }
    }

    async fn save_staff_upload(
        &self,
        ctx: &Context,
        metadata: &MediaFileMetadata,
        command: &crate::domain::StaffMediaCommand,
    ) -> Result<()> {
        self.save_metadata(ctx, metadata).await?;
        self.staff_command_plan(command, serde_json::to_vec(metadata).unwrap())
            .await?;
        Ok(())
    }

    async fn claim_staff_orphan(
        &self,
        ctx: &Context,
        id: &str,
        before: chrono::DateTime<Utc>,
        _job: &str,
    ) -> Result<Option<Box<dyn OrphanAssetClaim>>> {
        self.claim_orphaned_asset(ctx, id, before).await
    }

    async fn staff_cleanup_completed(&self, _app: &str, _job: &str, _file: &str) -> Result<bool> {
        Ok(false)
    }

    async fn save_metadata(&self, ctx: &Context, value: &MediaFileMetadata) -> Result<()> {
        self.0.lock().unwrap().insert(
            (require_app(ctx)?.to_string(), value.file_id.clone()),
            value.clone(),
        );
        Ok(())
    }
    async fn load_metadata(&self, ctx: &Context, id: &str) -> Result<Option<MediaFileMetadata>> {
        Ok(self
            .0
            .lock()
            .unwrap()
            .get(&(require_app(ctx)?.to_string(), id.to_string()))
            .cloned())
    }
    async fn load_by_hash(&self, ctx: &Context, hash: &str) -> Result<Option<MediaFileMetadata>> {
        let app = require_app(ctx)?;
        Ok(self
            .0
            .lock()
            .unwrap()
            .iter()
            .find(|((owner, _), value)| owner == app && value.sha256.as_deref() == Some(hash))
            .map(|(_, value)| value.clone()))
    }
    async fn delete_metadata(&self, ctx: &Context, id: &str) -> Result<()> {
        self.0
            .lock()
            .unwrap()
            .remove(&(require_app(ctx)?.to_string(), id.to_string()));
        Ok(())
    }
    async fn list_orphaned_assets(
        &self,
        ctx: &Context,
        before: chrono::DateTime<Utc>,
        limit: u32,
    ) -> Result<Vec<MediaFileMetadata>> {
        let app = require_app(ctx)?;
        Ok(self
            .0
            .lock()
            .unwrap()
            .iter()
            .filter(|((owner, _), value)| {
                owner == app
                    && value.reference_count == 0
                    && value.status == MediaAssetStatus::Pending
                    && value.grace_expires_at.is_some_and(|at| at <= before)
            })
            .take(limit as usize)
            .map(|(_, value)| value.clone())
            .collect())
    }
    async fn claim_orphaned_asset(
        &self,
        ctx: &Context,
        id: &str,
        before: chrono::DateTime<Utc>,
    ) -> Result<Option<Box<dyn OrphanAssetClaim>>> {
        let key = (require_app(ctx)?.to_string(), id.to_string());
        let mut map = self.0.lock().unwrap();
        let orphan = map.get(&key).is_some_and(|value| {
            value.reference_count == 0
                && value.status == MediaAssetStatus::Pending
                && value.grace_expires_at.is_some_and(|at| at <= before)
        });
        if !orphan {
            return Ok(None);
        }
        let asset = map.remove(&key);
        Ok(Some(Box::new(MemoryClaim {
            map: self.0.clone(),
            key,
            asset,
        })))
    }
    async fn update_status(
        &self,
        ctx: &Context,
        id: &str,
        status: MediaAssetStatus,
        grace: Option<chrono::DateTime<Utc>>,
    ) -> Result<()> {
        if let Some(value) = self
            .0
            .lock()
            .unwrap()
            .get_mut(&(require_app(ctx)?.to_string(), id.to_string()))
        {
            value.status = status;
            value.grace_expires_at = grace;
        }
        Ok(())
    }
}

#[derive(Default)]
pub(crate) struct Files(pub(crate) Mutex<HashMap<String, Vec<u8>>>);

#[async_trait::async_trait]
impl MediaLocalStore for Files {
    async fn write(&self, context: &UploadContext<'_>) -> Result<String> {
        let key = format!(
            "{}/{}",
            crate::domain::app_storage_segment(context.app_id),
            context.file_id
        );
        self.0
            .lock()
            .unwrap()
            .insert(key.clone(), context.payload.to_vec());
        Ok(key)
    }
    async fn open(&self, key: &str) -> Result<crate::domain::ports::LocalMediaReader> {
        let bytes = self.0.lock().unwrap().get(key).cloned().ok_or_else(|| {
            flare_im_server_runtime::flare_err!(ErrorCode::MessageNotFound, "file not found")
        })?;
        Ok(Box::new(std::io::Cursor::new(bytes)))
    }
    async fn delete(&self, key: &str) -> Result<()> {
        self.0.lock().unwrap().remove(key);
        Ok(())
    }
    fn base_url(&self) -> Option<String> {
        Some("https://media.test/files".to_string())
    }
}

#[derive(Default)]
pub(crate) struct Sessions(pub(crate) Mutex<HashMap<String, UploadSession>>);

#[async_trait::async_trait]
impl UploadSessionStore for Sessions {
    async fn create_session(&self, session: &UploadSession) -> Result<()> {
        self.0
            .lock()
            .unwrap()
            .insert(session.upload_id.clone(), session.clone());
        Ok(())
    }
    async fn create_staff_session(&self, session: &UploadSession) -> Result<bool> {
        use std::collections::hash_map::Entry;
        match self.0.lock().unwrap().entry(session.upload_id.clone()) {
            Entry::Vacant(slot) => {
                slot.insert(session.clone());
                Ok(true)
            }
            Entry::Occupied(_) => Ok(false),
        }
    }
    async fn update_session(
        &self,
        id: &str,
        apply: &crate::domain::ports::SessionUpdate<'_>,
    ) -> Result<Option<UploadSession>> {
        let mut sessions = self.0.lock().unwrap();
        let Some(session) = sessions.get_mut(id) else {
            return Ok(None);
        };
        let mut next = session.clone();
        if apply(&mut next)? {
            *session = next;
        }
        Ok(Some(session.clone()))
    }
    async fn get_session(&self, id: &str) -> Result<Option<UploadSession>> {
        Ok(self.0.lock().unwrap().get(id).cloned())
    }
    async fn upsert_session(&self, session: &UploadSession) -> Result<()> {
        self.create_session(session).await
    }
    async fn delete_session(&self, id: &str) -> Result<()> {
        self.0.lock().unwrap().remove(id);
        Ok(())
    }
    async fn claim_expired_sessions(
        &self,
        expired_before: chrono::DateTime<Utc>,
        _lease_until: chrono::DateTime<Utc>,
        limit: usize,
    ) -> Result<Vec<UploadSession>> {
        Ok(self
            .0
            .lock()
            .unwrap()
            .values()
            .filter(|session| session.expires_at < expired_before)
            .take(limit)
            .cloned()
            .collect())
    }
}

struct Fixture {
    service: MediaService,
    metadata: Arc<Metadata>,
    files: Arc<Files>,
    sessions: Arc<Sessions>,
    temporary: PathBuf,
    usage: UsageRecorder,
}

impl Fixture {
    fn new() -> Self {
        let metadata = Arc::new(Metadata::default());
        let files = Arc::new(Files::default());
        let sessions = Arc::new(Sessions::default());
        let temporary = std::env::temp_dir().join(format!("flare-media-sec05-{}", Uuid::new_v4()));
        let usage = UsageRecorder::unpublished("media-test");
        let service = MediaService::new(
            None,
            Some(metadata.clone()),
            None,
            None,
            Some(sessions.clone()),
            Some(files.clone()),
            MediaDomainConfig::new(3600, None, 60, temporary.clone(), 3600, 8 * 1024 * 1024),
        )
        .with_usage(usage.clone());
        Self {
            service,
            metadata,
            files,
            sessions,
            temporary,
            usage,
        }
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        std::fs::remove_dir_all(&self.temporary).expect("remove this test's temporary chunks");
    }
}

/// 网关签给终端用户的身份：签名层同时填 `user_id` 与 `actor_type=User` 的 actor。
pub(crate) fn ctx(app: &str, user: &str) -> Context {
    Context::root()
        .with_app_id(app)
        .with_user_id(user)
        .with_actor(flare_im_server_runtime::context::ActorContext::new(user))
}

struct VisibleAttachmentReader {
    message: Option<flare_im_core_protocol_grpc_types::common::Message>,
    unavailable: bool,
}

struct AttachmentObjects {
    fail: bool,
}
#[async_trait::async_trait]
impl crate::domain::ports::MediaObjectRepository for AttachmentObjects {
    async fn put_object(&self, context: &UploadContext<'_>) -> Result<String> {
        Ok(format!("{}/{}", context.app_id, context.file_id))
    }
    async fn delete_object(&self, _: &str) -> Result<()> {
        Ok(())
    }
    async fn presign_object(&self, _: &str, _: i64) -> Result<String> {
        if self.fail {
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::ServiceUnavailable,
                "signing unavailable"
            ));
        }
        Ok("https://objects.test/private?proof=opaque-test".into())
    }
    fn base_url(&self) -> Option<String> {
        Some("https://unsigned.test".into())
    }
    fn cdn_base_url(&self) -> Option<String> {
        Some("https://unsigned-cdn.test".into())
    }
    fn use_presigned_urls(&self) -> bool {
        true
    }
    fn bucket_name(&self) -> Option<String> {
        Some("private-test".into())
    }
}
#[async_trait::async_trait]
impl crate::domain::ports::MessageAttachmentReader for VisibleAttachmentReader {
    async fn read_staff_message(
        &self,
        context: &Context,
        message_id: &str,
    ) -> Result<Option<flare_im_core_protocol_grpc_types::common::Message>> {
        if self.unavailable {
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::ServiceUnavailable,
                "reader unavailable"
            ));
        }
        assert!(!message_id.is_empty());
        Ok(
            if context.app_id() == Some("app-a") && context.user_id() == Some("bob") {
                self.message.clone()
            } else {
                None
            },
        )
    }
}

async fn attachment_fixture(f: &Fixture) {
    let payload = b"private attachment";
    f.service
        .store_media_file(
            &ctx("app-a", "alice"),
            UploadContext {
                app_id: "app-a",
                file_id: "attachment-file",
                file_name: "attachment.txt",
                mime_type: "text/plain",
                file_size: payload.len() as i64,
                payload,
                file_category: "file".into(),
                user_id: "alice",
                trace_id: None,
                namespace: None,
                business_tag: None,
                metadata: HashMap::new(),
            },
        )
        .await
        .expect("owned upload");
}

fn readable_attachment() -> flare_im_core_protocol_grpc_types::common::Message {
    flare_im_core_protocol_grpc_types::common::Message {
        conversation_id: "chat-attachment".into(),
        conversation_seq: 7,
        sender_id: "alice".into(),
        status: flare_im_core_protocol_grpc_types::common::MessageStatus::Persisted as i32,
        content: Some(flare_im_core_protocol_grpc_types::common::MessageContent {
            content: Some(
                flare_im_core_protocol_grpc_types::common::message_content::Content::File(
                    flare_im_core_protocol_grpc_types::common::FileContent {
                        file_id: "attachment-file".into(),
                        ..Default::default()
                    },
                ),
            ),
        }),
        ..Default::default()
    }
}

#[tokio::test]
async fn app_user_media_reads_do_not_require_owner_grants_or_a_message_reader() {
    let mut f = Fixture::new();
    f.service.object_repo = Some(Arc::new(AttachmentObjects { fail: false }));
    attachment_fixture(&f).await;
    let bob = ctx("app-a", "bob");
    assert!(
        f.service
            .get_readable_metadata(&bob, "attachment-file")
            .await
            .is_ok()
    );
    assert!(
        f.service
            .create_presigned_url(&bob, "attachment-file", 60)
            .await
            .is_ok()
    );
    // A normal client does not need to submit the message's conversation/sequence.
    // Older clients that do supply a reference follow the same application policy.
    assert!(f.service.message_reader.is_none());
    assert!(
        f.service
            .create_message_presigned_url(&bob, "attachment-file", 60, "any-chat", 1)
            .await
            .is_ok()
    );
    f.service.message_reader = Some(Arc::new(VisibleAttachmentReader {
        message: Some(readable_attachment()),
        unavailable: true,
    }));
    assert!(
        f.service
            .create_message_presigned_url(&bob, "attachment-file", 60, "chat-attachment", 7)
            .await
            .is_ok()
    );
    assert!(
        f.service
            .get_readable_metadata(&ctx("app-a", "carol"), "attachment-file")
            .await
            .is_ok()
    );
    for denied in [ctx("app-b", "bob"), Context::root()] {
        assert!(
            f.service
                .get_readable_metadata(&denied, "attachment-file")
                .await
                .is_err()
        );
        assert!(
            f.service
                .create_presigned_url(&denied, "attachment-file", 60)
                .await
                .is_err()
        );
    }
    for (conversation, sequence) in [
        ("", 7),
        ("chat-attachment", 0),
        ("chat-attachment", i64::MAX),
    ] {
        assert!(
            f.service
                .create_message_presigned_url(&bob, "attachment-file", 60, conversation, sequence)
                .await
                .is_err()
        );
    }
}

#[tokio::test]
async fn app_user_media_reads_preserve_identity_and_management_boundaries() {
    let f = Fixture::new();
    attachment_fixture(&f).await;
    for denied in [
        Context::root().with_app_id("app-a").with_user_id("bob"),
        ctx("app-a", "alice").with_user_id("bob"),
        ctx("", "bob"),
        ctx("*", "bob"),
    ] {
        assert!(
            f.service
                .get_readable_metadata(&denied, "attachment-file")
                .await
                .is_err()
        );
    }
    let bob = ctx("app-a", "bob");
    // Presentation reads do not grant source-processing, reference management,
    // or owner mutation access.
    assert!(
        f.service
            .get_metadata(&bob, "attachment-file")
            .await
            .is_err()
    );
    assert!(
        f.service
            .list_references(&bob, "attachment-file")
            .await
            .is_err()
    );
    assert!(
        f.service
            .delete_media_file(&bob, "attachment-file")
            .await
            .is_err()
    );
    assert!(
        f.service
            .add_reference(
                &bob,
                "attachment-file",
                MediaReferenceScope {
                    namespace: "message".into(),
                    owner_id: "bob".into(),
                    business_tag: None,
                },
                HashMap::new()
            )
            .await
            .is_err()
    );
    assert!(
        f.service
            .remove_reference(&bob, "attachment-file", None)
            .await
            .is_err()
    );
    assert!(
        f.service
            .get_readable_metadata(&bob, "attachment-file")
            .await
            .is_ok()
    );
}

#[tokio::test]
async fn upload_and_management_enforce_owner_presentation_reads_enforce_app() {
    let f = Fixture::new();
    let a = ctx("app-a", "same-user");
    let b = ctx("app-b", "same-user");
    let other = ctx("app-a", "other-user");
    let data = b"app-owned bytes";
    let input = UploadContext {
        app_id: "app-a",
        file_id: "file",
        file_name: "file.txt",
        mime_type: "text/plain",
        file_size: data.len() as i64,
        payload: data,
        file_category: "file".to_string(),
        user_id: "same-user",
        trace_id: None,
        namespace: None,
        business_tag: None,
        metadata: HashMap::from([
            ("app_id".to_string(), "app-b".to_string()),
            (
                STORAGE_PATH_METADATA_KEY.to_string(),
                "app-b/stolen".to_string(),
            ),
            (
                STORAGE_BUCKET_METADATA_KEY.to_string(),
                "foreign".to_string(),
            ),
        ]),
    };
    let saved = f.service.store_media_file(&a, input).await.unwrap();
    assert_eq!(saved.owner_id.as_deref(), Some("same-user"));
    assert_eq!(
        saved.metadata.get("app_id").map(String::as_str),
        Some("app-a")
    );
    assert_eq!(saved.storage_path(), Some("app-a/file"));
    assert!(saved.storage_bucket().is_none());
    assert_eq!(
        f.service.download_local_file(&a, "file").await.unwrap(),
        data
    );
    for forbidden in [&b, &Context::root()] {
        assert!(f.service.get_metadata(forbidden, "file").await.is_err());
        assert!(
            f.service
                .create_presigned_url(forbidden, "file", 60)
                .await
                .is_err()
        );
        assert!(
            f.service
                .download_local_file(forbidden, "file")
                .await
                .is_err()
        );
    }
    assert!(f.service.get_metadata(&other, "file").await.is_err());
    assert!(
        f.service
            .get_readable_metadata(&other, "file")
            .await
            .is_ok()
    );
    assert!(
        f.service
            .create_presigned_url(&other, "file", 60)
            .await
            .is_ok()
    );
    assert_eq!(
        f.service.download_local_file(&other, "file").await.unwrap(),
        data
    );
    assert!(f.service.delete_media_file(&other, "file").await.is_err());
    // An old storage key is not rebuilt/prefixed on read.
    let mut legacy = saved;
    legacy.storage_path = Some("old-layout/object.txt".to_string());
    f.files
        .0
        .lock()
        .unwrap()
        .insert("old-layout/object.txt".to_string(), data.to_vec());
    f.metadata.save_metadata(&a, &legacy).await.unwrap();
    assert_eq!(
        f.service.download_local_file(&a, "file").await.unwrap(),
        data
    );
    // Unknown ownership still blocks management, while presentation reads use the application policy.
    legacy.owner_id = None;
    f.metadata.save_metadata(&a, &legacy).await.unwrap();
    assert!(f.service.get_metadata(&a, "file").await.is_err());
    assert!(
        f.service
            .get_readable_metadata(&other, "file")
            .await
            .is_ok()
    );
    legacy.access_type = FileAccessType::Public;
    f.metadata.save_metadata(&a, &legacy).await.unwrap();
    assert!(f.service.get_metadata(&other, "file").await.is_ok());
    assert!(f.service.delete_media_file(&other, "file").await.is_err());
    assert!(f.service.get_metadata(&b, "file").await.is_err());
}

/// 用量：新对象登记计 `media.bytes_stored`（added），本地读出计 `media.bytes_egress`，删除计
/// removed；本地文件的下载签名不计出口（字节随后经本地读出计），跨应用被拒的读不计。
#[tokio::test]
async fn usage_follows_the_stored_served_signed_and_removed_bytes_of_the_app() {
    let f = Fixture::new();
    let a = ctx("app-a", "owner");
    let data = b"0123456789";
    let input = UploadContext {
        app_id: "app-a",
        file_id: "file",
        file_name: "file.txt",
        mime_type: "text/plain",
        file_size: data.len() as i64,
        payload: data,
        file_category: "file".to_string(),
        user_id: "owner",
        trace_id: None,
        namespace: None,
        business_tag: None,
        metadata: HashMap::new(),
    };
    f.service.store_media_file(&a, input).await.unwrap();
    f.service.download_local_file(&a, "file").await.unwrap();
    f.service
        .create_presigned_url(&a, "file", 60)
        .await
        .unwrap();
    assert!(
        f.service
            .download_local_file(&ctx("app-b", "owner"), "file")
            .await
            .is_err()
    );
    f.service.delete_media_file(&a, "file").await.unwrap();

    let readings: Vec<_> = f
        .usage
        .live()
        .into_iter()
        .map(|reading| (reading.app, reading.meter, reading.dims, reading.value))
        .collect();
    let app = || "app-a".to_string();
    assert_eq!(
        readings,
        [
            (app(), "media.bytes_stored", vec![("op", "added")], 10),
            (app(), "media.bytes_stored", vec![("op", "removed")], 10),
            (app(), "media.bytes_egress", vec![], 10),
        ]
    );
}

#[tokio::test]
async fn cleanup_without_metadata_or_storage_is_unavailable_not_an_empty_success() {
    let mut f = Fixture::new();
    f.service.metadata_store = None;
    let caller = ctx("a", "admin");
    assert_eq!(
        f.service
            .cleanup_orphaned_assets(&caller, 1)
            .await
            .unwrap_err()
            .code(),
        Some(ErrorCode::ServiceUnavailable)
    );
    f.service.metadata_store = Some(f.metadata.clone());
    f.service.local_store = None;
    assert_eq!(
        f.service
            .cleanup_orphaned_assets(&caller, 1)
            .await
            .unwrap_err()
            .code(),
        Some(ErrorCode::ServiceUnavailable)
    );
}

#[tokio::test]
async fn cleanup_only_deletes_selected_app_and_honors_limit() {
    let f = Fixture::new();
    for (app, id) in [("a", "same-file"), ("a", "second-file"), ("b", "same-file")] {
        let asset = MediaFileMetadata {
            file_id: id.to_string(),
            reference_count: 0,
            status: MediaAssetStatus::Pending,
            grace_expires_at: Some(Utc::now() - Duration::seconds(10)),
            storage_path: Some(format!("{app}/{id}")),
            metadata: HashMap::from([(
                MEDIA_LIFECYCLE_SCOPE_METADATA_KEY.to_string(),
                MESSAGE_MEDIA_LIFECYCLE_SCOPE.to_string(),
            )]),
            ..Default::default()
        };
        f.metadata
            .save_metadata(&ctx(app, "admin"), &asset)
            .await
            .unwrap();
        f.files
            .0
            .lock()
            .unwrap()
            .insert(format!("{app}/{id}"), vec![1]);
    }
    assert_eq!(
        f.service
            .cleanup_orphaned_assets(&ctx("a", "admin"), 1)
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        f.metadata
            .list_orphaned_assets(&ctx("a", "admin"), Utc::now(), 100)
            .await
            .unwrap()
            .len(),
        1
    );
    assert!(
        f.metadata
            .load_metadata(&ctx("b", "admin"), "same-file")
            .await
            .unwrap()
            .is_some()
    );
    assert!(f.files.0.lock().unwrap().contains_key("b/same-file"));
    assert!(
        f.service
            .cleanup_orphaned_assets(&Context::root(), 1)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn multipart_requires_session_app_and_owner_before_io_or_abort() {
    let f = Fixture::new();
    let a = ctx("a", "owner");
    let initial = f
        .service
        .initiate_multipart_upload(
            &a,
            MultipartUploadInit {
                file_name: "x.txt".to_string(),
                mime_type: "text/plain".to_string(),
                file_type: "file".to_string(),
                file_size: Some(1),
                chunk_size: 256 * 1024,
                user_id: "spoofed".to_string(),
                namespace: None,
                business_tag: None,
                trace_id: None,
                metadata: HashMap::new(),
            },
        )
        .await
        .unwrap();
    let id = &initial.upload_id;
    let mut session = f.sessions.get_session(id).await.unwrap().unwrap();
    assert_eq!(session.app_id, "a");
    assert_eq!(session.actor_id, "owner");
    for wrong in [ctx("b", "owner"), ctx("a", "other")] {
        assert!(f.service.abort_multipart_upload(&wrong, id).await.is_err());
        assert!(
            f.service
                .complete_multipart_upload(&wrong, id)
                .await
                .is_err()
        );
        assert!(
            f.service
                .upload_multipart_chunk(
                    &wrong,
                    MultipartChunkPayload {
                        upload_id: id.clone(),
                        chunk_index: 0,
                        bytes: vec![1]
                    }
                )
                .await
                .is_err()
        );
    }
    session.app_id.clear();
    f.sessions.upsert_session(&session).await.unwrap();
    assert!(f.service.abort_multipart_upload(&a, id).await.is_err());
    assert!(f.sessions.get_session(id).await.unwrap().is_some());
    // Direct upload uses the same stored ownership guard before status/abort.
    session.app_id = "a".to_string();
    session.transport_kind = Some(DirectUploadTransportKind::SinglePut);
    f.sessions.upsert_session(&session).await.unwrap();
    assert!(
        f.service
            .get_direct_upload_status(&ctx("b", "owner"), id)
            .await
            .is_err()
    );
    assert!(
        f.service
            .abort_direct_upload(&ctx("b", "owner"), id)
            .await
            .is_err()
    );
    assert!(f.service.get_direct_upload_status(&a, id).await.is_ok());
    // Missing sessions never reach cleanup; invalid IDs cannot form chunk paths.
    f.service
        .abort_multipart_upload(&a, "../outside")
        .await
        .unwrap();
    assert!(f.service.session_dir("../outside").is_err());
    assert!(f.service.session_dir("/tmp").is_err());
}

/// 签名层给 AppAdmin 也填 `user_id`（员工 id）。员工、服务、系统主体的数字 id 与 IM 用户
/// 号段可能相同，凭同号不能成为用户媒资的属主：读不到私有文件、删不了文件、碰不到上传会话、
/// 也不能以该用户名义上传。公开文件仍按应用可读。
#[tokio::test]
async fn employee_and_service_principals_never_count_as_the_im_owner() {
    use flare_im_server_runtime::context::{ActorContext, ActorType};
    let f = Fixture::new();
    let owner = ctx("app-a", "1001");
    let data = b"owner bytes";
    let saved = f
        .service
        .store_media_file(
            &owner,
            UploadContext {
                app_id: "app-a",
                file_id: "private-file",
                file_name: "file.txt",
                mime_type: "text/plain",
                file_size: data.len() as i64,
                payload: data,
                file_category: "file".to_string(),
                user_id: "1001",
                trace_id: None,
                namespace: None,
                business_tag: None,
                metadata: HashMap::new(),
            },
        )
        .await
        .unwrap();
    assert_eq!(saved.owner_id.as_deref(), Some("1001"));
    let session = f
        .service
        .initiate_multipart_upload(
            &owner,
            MultipartUploadInit {
                file_name: "x.txt".to_string(),
                mime_type: "text/plain".to_string(),
                file_type: "file".to_string(),
                file_size: Some(1),
                chunk_size: 256 * 1024,
                user_id: "1001".to_string(),
                namespace: None,
                business_tag: None,
                trace_id: None,
                metadata: HashMap::new(),
            },
        )
        .await
        .unwrap();

    // 同应用、同数字 id，但签名主体不是 IM 用户。
    let impostor = |actor_type: ActorType| {
        Context::root()
            .with_app_id("app-a")
            .with_user_id("1001")
            .with_actor(ActorContext::new("1001").with_type(actor_type))
    };
    for actor_type in [ActorType::AppAdmin, ActorType::Service, ActorType::System] {
        let as_owner = impostor(actor_type);
        assert_eq!(
            f.service
                .get_metadata(&as_owner, "private-file")
                .await
                .unwrap_err()
                .code(),
            Some(ErrorCode::PermissionDenied),
            "{actor_type:?}"
        );
        assert!(
            f.service
                .create_presigned_url(&as_owner, "private-file", 60)
                .await
                .is_err()
        );
        assert!(
            f.service
                .download_local_file(&as_owner, "private-file")
                .await
                .is_err()
        );
        assert!(
            f.service
                .delete_media_file(&as_owner, "private-file")
                .await
                .is_err()
        );
        assert!(
            f.service
                .abort_multipart_upload(&as_owner, &session.upload_id)
                .await
                .is_err()
        );
        assert!(
            f.service
                .upload_multipart_chunk(
                    &as_owner,
                    MultipartChunkPayload {
                        upload_id: session.upload_id.clone(),
                        chunk_index: 0,
                        bytes: vec![1],
                    },
                )
                .await
                .is_err()
        );
        assert_eq!(
            f.service
                .store_media_file(
                    &as_owner,
                    UploadContext {
                        app_id: "app-a",
                        file_id: "forged",
                        file_name: "file.txt",
                        mime_type: "text/plain",
                        file_size: 1,
                        payload: b"x",
                        file_category: "file".to_string(),
                        user_id: "1001",
                        trace_id: None,
                        namespace: None,
                        business_tag: None,
                        metadata: HashMap::new(),
                    },
                )
                .await
                .unwrap_err()
                .code(),
            Some(ErrorCode::PermissionDenied),
            "{actor_type:?}"
        );
    }
    // A User actor whose signed id differs from the context user is not the owner either.
    let mismatched = Context::root()
        .with_app_id("app-a")
        .with_user_id("1001")
        .with_actor(ActorContext::new("2002"));
    assert!(
        f.service
            .get_metadata(&mismatched, "private-file")
            .await
            .is_err()
    );
    // The owner keeps every right; the session and file are untouched by the refusals.
    assert!(f.service.get_metadata(&owner, "private-file").await.is_ok());
    assert!(
        f.sessions
            .get_session(&session.upload_id)
            .await
            .unwrap()
            .is_some()
    );
    // Public files stay readable by any principal of the app, including administrators.
    let mut public = f
        .service
        .get_metadata(&owner, "private-file")
        .await
        .unwrap();
    public.access_type = FileAccessType::Public;
    f.metadata.save_metadata(&owner, &public).await.unwrap();
    assert!(
        f.service
            .get_metadata(&impostor(ActorType::AppAdmin), "private-file")
            .await
            .is_ok()
    );
}

#[test]
fn app_key_encoding_is_injective_and_cannot_escape_its_segment() {
    use crate::domain::app_storage_segment as encode;
    assert_eq!(encode("123"), "123");
    assert_eq!(encode("app-A"), "app-A");
    assert_eq!(encode("../other"), "%2E%2E%2Fother");
    assert_ne!(encode("a/b"), encode("a%2Fb"));
    assert_ne!(encode("A"), encode("a"));
}

struct DownloadObjects {
    captured: Mutex<Vec<flare_im_core_contracts::media_response::MediaResponseHeaders>>,
}
#[async_trait::async_trait]
impl crate::domain::ports::MediaObjectRepository for DownloadObjects {
    async fn put_object(&self, context: &UploadContext<'_>) -> Result<String> {
        Ok(format!("{}/{}", context.app_id, context.file_id))
    }
    async fn delete_object(&self, _: &str) -> Result<()> {
        Ok(())
    }
    async fn presign_object(&self, _: &str, _: i64) -> Result<String> {
        Ok("https://objects.test/inline".into())
    }
    async fn presign_object_with_response_headers(
        &self,
        _: &str,
        _: i64,
        headers: &flare_im_core_contracts::media_response::MediaResponseHeaders,
    ) -> Result<String> {
        self.captured.lock().unwrap().push(headers.clone());
        Ok("https://objects.test/download?X-Amz-Signature=unit-test".into())
    }
    fn base_url(&self) -> Option<String> {
        Some("https://unsigned.test".into())
    }
    fn cdn_base_url(&self) -> Option<String> {
        Some("https://cdn.test".into())
    }
    fn use_presigned_urls(&self) -> bool {
        true
    }
    fn bucket_name(&self) -> Option<String> {
        Some("private-test".into())
    }
}

#[tokio::test]
async fn download_options_preserve_application_authority_ttl_usage_and_inline_behavior() {
    use flare_im_core_contracts::media_response::MediaResponseHeaders;
    let mut f = Fixture::new();
    let objects = Arc::new(DownloadObjects {
        captured: Mutex::new(Vec::new()),
    });
    f.service.object_repo = Some(objects.clone());
    attachment_fixture(&f).await;
    let reader = ctx("app-a", "bob");
    let inline = f
        .service
        .create_file_url_with_options(
            &reader,
            "attachment-file",
            60,
            None,
            false,
            &MediaResponseHeaders::default(),
        )
        .await
        .unwrap();
    assert_eq!(inline.url, "https://objects.test/inline");
    assert!(objects.captured.lock().unwrap().is_empty());
    let download = f
        .service
        .create_file_url_with_options(
            &reader,
            "attachment-file",
            60,
            None,
            true,
            &MediaResponseHeaders::default(),
        )
        .await
        .unwrap();
    assert_eq!(
        download.url,
        "https://objects.test/download?X-Amz-Signature=unit-test"
    );
    assert!(download.cdn_url.is_empty());
    assert!(download.expires_at <= Utc::now() + Duration::seconds(60));
    {
        let captured = objects.captured.lock().unwrap();
        assert_eq!(captured.len(), 1);
        assert_eq!(
            captured[0].content_disposition.as_deref(),
            Some("attachment; filename=\"attachment.txt\"; filename*=UTF-8''attachment.txt")
        );
    }
    let egress = f
        .usage
        .live()
        .into_iter()
        .find(|reading| reading.meter == "media.bytes_egress")
        .unwrap();
    assert_eq!(egress.value, 2 * b"private attachment".len() as u64);
    for denied in [ctx("app-b", "bob"), Context::root()] {
        assert!(
            f.service
                .create_file_url_with_options(
                    &denied,
                    "attachment-file",
                    60,
                    None,
                    true,
                    &MediaResponseHeaders::default()
                )
                .await
                .is_err()
        );
    }
    assert!(
        f.service
            .delete_media_file(&reader, "attachment-file")
            .await
            .is_err()
    );
    assert!(
        f.service
            .list_references(&reader, "attachment-file")
            .await
            .is_err()
    );
}

#[tokio::test]
async fn local_download_options_keep_the_existing_authenticated_url_and_filename_rules() {
    use flare_im_core_contracts::media_response::MediaResponseHeaders;
    let f = Fixture::new();
    attachment_fixture(&f).await;
    let reader = ctx("app-a", "bob");
    let inline = f
        .service
        .create_file_url_with_options(
            &reader,
            "attachment-file",
            60,
            None,
            false,
            &MediaResponseHeaders::default(),
        )
        .await
        .unwrap();
    let download = f
        .service
        .create_file_url_with_options(
            &reader,
            "attachment-file",
            60,
            None,
            true,
            &MediaResponseHeaders::default(),
        )
        .await
        .unwrap();
    let original = url::Url::parse(&inline.url).unwrap();
    let url = url::Url::parse(&download.url).unwrap();
    assert_eq!(url.scheme(), original.scheme());
    assert_eq!(url.host_str(), original.host_str());
    assert_eq!(url.path(), original.path());
    assert_eq!(
        url.query_pairs()
            .find(|(key, _)| key == "download")
            .unwrap()
            .1,
        "true"
    );
    assert!(download.cdn_url.is_empty());
    let mut metadata = f
        .service
        .get_readable_metadata(&reader, "attachment-file")
        .await
        .unwrap();
    metadata.file_name = "name.txt\r\nX-Evil: 1".into();
    f.metadata.save_metadata(&reader, &metadata).await.unwrap();
    assert_eq!(
        f.service
            .create_file_url_with_options(
                &reader,
                "attachment-file",
                60,
                None,
                true,
                &MediaResponseHeaders::default()
            )
            .await
            .unwrap_err()
            .code(),
        Some(ErrorCode::InvalidParameter)
    );
    let headers = MediaResponseHeaders::from_request(&HashMap::from([(
        "Content-Type".into(),
        "text/html".into(),
    )]))
    .unwrap();
    assert_eq!(
        f.service
            .create_file_url_with_options(&reader, "attachment-file", 60, None, false, &headers)
            .await
            .unwrap_err()
            .code(),
        Some(ErrorCode::InvalidParameter)
    );
}
