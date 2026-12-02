//! 直传大小约束与过期上传会话回收：真实领域编排，内存端口。存储侧按 signed headers 拒绝
//! 长度不符的单次 PUT 与分片由 S3 实现与存储负责（`s3.rs` 断言签名里有 content-length），
//! 这里覆盖每片签入的长度、完成时的兜底核对与错误优先级，以及回收任务。
use super::super::isolation_tests::{Metadata, ctx};
use super::*;
use crate::domain::UploadFileSpec;
use crate::domain::ports::{MediaObjectRepository, UploadSessionStore};
use crate::domain::write_repo::MediaMetadataStore;
use crate::infrastructure::adapters::upload_session_memory::MemoryUploadSessionStore;
use std::sync::{Arc, Mutex};

#[path = "reclaim_tests/direct_upload_tests.rs"]
mod direct_upload_tests;
#[path = "reclaim_tests/expiry_tests.rs"]
mod expiry_tests;
#[path = "reclaim_tests/races_tests.rs"]
mod races_tests;
#[path = "reclaim_tests/retries_tests.rs"]
mod retries_tests;

const STORAGE_UPLOAD_ID: &str = "storage-upload-1";

/// 记录调用的私有桶：对象大小由测试按“客户端实际写了多少”设定。
#[derive(Default)]
struct RecordingBucket {
    objects: Mutex<HashMap<String, i64>>,
    deleted: Mutex<Vec<String>>,
    aborted: Mutex<Vec<(String, String)>>,
    /// (object_key, content_length, expires_in)
    presigned_puts: Mutex<Vec<(String, i64, i64)>>,
    /// (part_number, content_length)
    presigned_parts: Mutex<Vec<(u32, i64)>>,
    /// 每次合并分片的对象 key。
    completed: Mutex<Vec<String>>,
    /// 每次合并请求提交给存储的分片（含被拒的）。
    merge_requests: Mutex<Vec<Vec<UploadedPartRecord>>>,
    /// 为真时删除对象失败（存储暂时不可用）。
    fail_deletes: Mutex<bool>,
    /// 设了就在合并里停住：先通知第一个，等第二个通知了才合并（模拟耗时的大文件合并）。
    merge_gate: Mutex<Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>>,
}

impl RecordingBucket {
    fn client_wrote(&self, key: &str, size: i64) {
        self.objects.lock().unwrap().insert(key.to_string(), size);
    }
    fn holds(&self, key: &str) -> bool {
        self.objects.lock().unwrap().contains_key(key)
    }
}

#[async_trait::async_trait]
impl MediaObjectRepository for RecordingBucket {
    async fn put_object(&self, _context: &UploadContext<'_>) -> Result<String> {
        Err(flare_im_server_runtime::flare_err!(
            ErrorCode::InternalError,
            "direct upload never streams through Media"
        ))
    }
    async fn delete_object(&self, object_path: &str) -> Result<()> {
        if *self.fail_deletes.lock().unwrap() {
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::NetworkError,
                "storage unavailable"
            ));
        }
        self.objects.lock().unwrap().remove(object_path);
        self.deleted.lock().unwrap().push(object_path.to_string());
        Ok(())
    }
    async fn presign_object(&self, object_path: &str, _expires_in: i64) -> Result<String> {
        Ok(format!(
            "https://bucket.test/{object_path}?X-Amz-Signature=get"
        ))
    }
    async fn presign_put_object(
        &self,
        object_path: &str,
        _content_type: &str,
        content_length: i64,
        expires_in: i64,
    ) -> Result<String> {
        self.presigned_puts.lock().unwrap().push((
            object_path.to_string(),
            content_length,
            expires_in,
        ));
        Ok(format!(
            "https://bucket.test/{object_path}?X-Amz-Signature=put"
        ))
    }
    async fn create_multipart_upload(
        &self,
        _object_path: &str,
        _content_type: &str,
    ) -> Result<String> {
        Ok(STORAGE_UPLOAD_ID.to_string())
    }
    async fn presign_upload_part(
        &self,
        object_path: &str,
        _upload_id: &str,
        part_number: u32,
        content_length: i64,
        _expires_in: i64,
    ) -> Result<String> {
        self.presigned_parts
            .lock()
            .unwrap()
            .push((part_number, content_length));
        Ok(format!(
            "https://bucket.test/{object_path}?partNumber={part_number}"
        ))
    }
    async fn complete_multipart_upload(
        &self,
        object_path: &str,
        _upload_id: &str,
        parts: &[UploadedPartRecord],
    ) -> Result<()> {
        self.merge_requests.lock().unwrap().push(parts.to_vec());
        let gate = self.merge_gate.lock().unwrap().take();
        if let Some((entered, release)) = gate {
            entered.notify_one();
            release.notified().await;
        }
        // 与 S3 一致：已合并或已中止的分片上传不能再合并（存储回 NoSuchUpload，S3 实现映射
        // 成参数错误）。
        let gone = self
            .completed
            .lock()
            .unwrap()
            .iter()
            .any(|key| key == object_path)
            || self
                .aborted
                .lock()
                .unwrap()
                .iter()
                .any(|(key, _)| key == object_path);
        if gone {
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::InvalidParameter,
                "multipart upload no longer exists; start a new upload"
            ));
        }
        // 合并后的对象大小由测试事先用 client_wrote 设定（模拟不校验 signed headers 的存储）。
        self.completed.lock().unwrap().push(object_path.to_string());
        Ok(())
    }
    async fn abort_multipart_upload(&self, object_path: &str, upload_id: &str) -> Result<()> {
        self.aborted
            .lock()
            .unwrap()
            .push((object_path.to_string(), upload_id.to_string()));
        Ok(())
    }
    async fn stat_object(&self, object_path: &str) -> Result<Option<ObjectStat>> {
        let size = self.objects.lock().unwrap().get(object_path).copied();
        Ok(size.map(|size| ObjectStat {
            size: Some(size),
            etag: None,
        }))
    }
    fn base_url(&self) -> Option<String> {
        Some("https://bucket.test".to_string())
    }
    fn cdn_base_url(&self) -> Option<String> {
        None
    }
    fn use_presigned_urls(&self) -> bool {
        true
    }
    fn bucket_name(&self) -> Option<String> {
        Some("media".to_string())
    }
}

/// 会话有效期（秒）；单次 PUT 地址的默认有效期刻意比它长。
const SESSION_TTL: i64 = 600;
const DEFAULT_URL_TTL: i64 = 3600;

struct Fixture {
    service: MediaService,
    bucket: Arc<RecordingBucket>,
    metadata: Arc<Metadata>,
    sessions: Arc<MemoryUploadSessionStore>,
    chunks: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        Self::with(
            |metadata| metadata as Arc<dyn MediaMetadataStore>,
            |sessions| sessions as Arc<dyn UploadSessionStore>,
        )
    }

    /// 服务经包装后的端口访问存储，测试仍直接读写里面的内存存储。
    fn with(
        metadata_port: impl FnOnce(Arc<Metadata>) -> Arc<dyn MediaMetadataStore>,
        sessions_port: impl FnOnce(Arc<MemoryUploadSessionStore>) -> Arc<dyn UploadSessionStore>,
    ) -> Self {
        let bucket = Arc::new(RecordingBucket::default());
        let metadata = Arc::new(Metadata::default());
        let sessions = Arc::new(MemoryUploadSessionStore::new());
        let chunks = std::env::temp_dir().join(format!("flare-media-reclaim-{}", Uuid::new_v4()));
        let service = MediaService::new(
            Some(bucket.clone()),
            Some(metadata_port(metadata.clone())),
            None,
            None,
            Some(sessions_port(sessions.clone())),
            None,
            MediaDomainConfig::new(
                DEFAULT_URL_TTL,
                None,
                60,
                chunks.clone(),
                SESSION_TTL,
                8 * 1024 * 1024,
            ),
        );
        Self {
            service,
            bucket,
            metadata,
            sessions,
            chunks,
        }
    }

    async fn initiate(&self, size: i64) -> DirectUploadSessionState {
        self.service
            .initiate_direct_upload(
                &owner(),
                &UploadFileSpec {
                    file_name: "photo.png".to_string(),
                    mime_type: "image/png".to_string(),
                    file_size: size,
                    ..Default::default()
                },
                8 * 1024 * 1024,
                None,
                None,
                None,
            )
            .await
            .unwrap()
    }

    /// 回收时刻：会话有效期加宽限期之后。
    fn after_expiry(&self) -> chrono::DateTime<Utc> {
        Utc::now() + Duration::seconds(SESSION_TTL + UPLOAD_SESSION_RECLAIM_GRACE_SECONDS + 5)
    }

    async fn stored_session(&self, upload_id: &str) -> Option<UploadSession> {
        self.sessions.stored(upload_id).await
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.chunks);
    }
}

fn owner() -> Context {
    ctx("tenant-a", "owner")
}
