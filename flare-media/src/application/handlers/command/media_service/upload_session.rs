//! 上传会话：分片目录、合并、直传会话状态、落库与缓存、上传上下文。

use super::*;
use crate::domain::aggregate::{require_app, require_owner};

impl MediaService {
    pub(super) fn compute_sha256(&self, payload: &[u8]) -> String {
        let mut hasher = Sha256::new();
        hasher.update(payload);
        format!("{:x}", hasher.finalize())
    }

    pub(super) fn session_dir(&self, upload_id: &str) -> Result<PathBuf> {
        let valid = Uuid::parse_str(upload_id).is_ok_and(|id| id.to_string() == upload_id);
        if !valid {
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::InvalidParameter,
                "invalid upload session id"
            ));
        }
        Ok(self.config.chunk_root_dir.join(upload_id))
    }

    pub(super) async fn ensure_session_dir(&self, upload_id: &str) -> Result<PathBuf> {
        let dir = self.session_dir(upload_id)?;
        fs::create_dir_all(&dir).await.map_err(|e| {
            map_infra_error(
                e,
                ErrorCode::InternalError,
                format!("failed to prepare session directory {:?}", dir),
            )
        })?;
        Ok(dir)
    }

    pub(super) async fn assemble_payload(
        &self,
        upload_id: &str,
        chunks: &[u32],
    ) -> Result<Vec<u8>> {
        let dir = self.session_dir(upload_id)?;
        let mut payload = Vec::new();

        for index in chunks {
            let chunk_path = dir.join(format!("{:06}.part", index));
            let mut file = fs::File::open(&chunk_path).await.map_err(|e| {
                map_infra_error(
                    e,
                    ErrorCode::InternalError,
                    format!("missing chunk file {:?}", chunk_path),
                )
            })?;
            let mut buffer = Vec::new();
            file.read_to_end(&mut buffer).await.map_err(|e| {
                map_infra_error(
                    e,
                    ErrorCode::InternalError,
                    format!("failed to read chunk {:?}", chunk_path),
                )
            })?;
            payload.extend_from_slice(&buffer);
        }

        Ok(payload)
    }

    pub(super) async fn cleanup_chunks(&self, upload_id: &str) -> Result<()> {
        let dir = self.session_dir(upload_id)?;
        if fs::metadata(&dir).await.is_ok() {
            fs::remove_dir_all(&dir).await.map_err(|e| {
                map_infra_error(
                    e,
                    ErrorCode::InternalError,
                    format!("failed to cleanup chunk directory {:?}", dir),
                )
            })?;
        }
        Ok(())
    }

    pub(super) fn ensure_direct_session(&self, session: &UploadSession) -> Result<()> {
        if session.transport_kind.is_none() {
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::InvalidParameter,
                "upload session is not a direct upload session"
            ));
        }
        Ok(())
    }

    pub(super) fn direct_state_from_session(
        &self,
        session: &UploadSession,
    ) -> DirectUploadSessionState {
        DirectUploadSessionState {
            upload_id: session.upload_id.clone(),
            file_id: session
                .file_id
                .clone()
                .unwrap_or_else(|| session.upload_id.clone()),
            transport_kind: session
                .transport_kind
                .unwrap_or(DirectUploadTransportKind::SinglePut),
            bucket: session.bucket.clone().unwrap_or_default(),
            object_key: session.object_key.clone().unwrap_or_default(),
            storage_upload_id: session.storage_upload_id.clone(),
            part_size: session.chunk_size,
            total_size: session.total_size.unwrap_or_default(),
            total_parts: session.total_parts.unwrap_or(1),
            upload_url: session.single_part_upload_url.clone(),
            uploaded_parts: session.uploaded_parts.clone(),
            uploaded_size: session.uploaded_size,
            expires_at: session.expires_at,
        }
    }

    pub(super) async fn persist_direct_upload_metadata(
        &self,
        ctx: &Context,
        session: &UploadSession,
        object_key: &str,
        file_id: &str,
        file_size: i64,
        staff: Option<&crate::domain::StaffMediaCommand>,
    ) -> Result<MediaFileMetadata> {
        let bucket = session.bucket.as_deref().unwrap_or_default();
        let mut metadata_map = Self::direct_upload_metadata_map(session, bucket, object_key);
        let empty = [];
        let scope_file_category = session
            .metadata
            .get(FILE_CATEGORY_METADATA_KEY)
            .cloned()
            .unwrap_or_else(|| {
                infer_file_category(Some(session.file_type.as_str()), &session.mime_type)
            });
        let mut scope_context = UploadContext {
            app_id: require_app(ctx)?,
            file_id,
            file_name: &session.file_name,
            mime_type: &session.mime_type,
            file_size,
            payload: &empty,
            file_category: scope_file_category,
            user_id: session.actor_id.as_str(),
            trace_id: session.trace_id.as_deref(),
            namespace: session.namespace.as_deref(),
            business_tag: session.business_tag.as_deref(),
            metadata: metadata_map.clone(),
        };
        let message_managed = Self::is_message_lifecycle_context(&scope_context);
        Self::stamp_lifecycle_scope(&mut metadata_map, message_managed);
        scope_context.metadata = metadata_map.clone();

        let (url, cdn_url) = self.direct_upload_urls(session, object_key);

        let (reference_count, status, grace_expires_at) = Self::initial_lifecycle_state(
            message_managed,
            self.reference_store.is_some(),
            self.config.orphan_grace_seconds,
        );

        let mut metadata = MediaFileMetadata {
            owner_id: Some(if session.actor_kind == UploadActorKind::Staff {
                require_app(ctx)?.to_owned()
            } else {
                require_owner(ctx)?.to_owned()
            }),
            owner_kind: if session.actor_kind == UploadActorKind::Staff {
                MediaOwnerKind::Application
            } else {
                MediaOwnerKind::User
            },
            purpose: session.purpose,
            file_id: file_id.to_string(),
            file_name: session.file_name.clone(),
            mime_type: session.mime_type.clone(),
            file_size,
            url,
            cdn_url,
            md5: None,
            sha256: session
                .full_sha256
                .clone()
                .or(session.head_tail_sha256.clone()),
            metadata: metadata_map,
            uploaded_at: Utc::now(),
            reference_count,
            status,
            grace_expires_at,
            access_type: if session.actor_kind == UploadActorKind::User
                && session.purpose == MediaPurpose::Avatar
            {
                FileAccessType::Public
            } else {
                FileAccessType::Private
            },
            storage_bucket: Some(bucket.to_string()),
            storage_path: Some(object_key.to_string()),
        };

        if let Some(command) = staff {
            self.staff_metadata()?
                .save_staff_upload(ctx, &metadata, command)
                .await?;
            if let Some(cache) = &self.metadata_cache {
                cache.cache_metadata(ctx, &metadata).await.ok();
            }
        } else {
            self.save_and_cache(ctx, &metadata).await?;
        }
        self.usage
            .media_stored(require_app(ctx)?, usage_bytes(file_size));

        if let (Some(scope), Some(_)) = (
            self.extract_reference_scope(&scope_context),
            self.reference_store.as_ref(),
        ) {
            self.ensure_reference(ctx, &mut metadata, &scope_context, &scope)
                .await?;
        }

        Ok(metadata)
    }

    /// Session metadata plus the storage location and public-avatar marker of the stored object.
    fn direct_upload_metadata_map(
        session: &UploadSession,
        bucket: &str,
        object_key: &str,
    ) -> HashMap<String, String> {
        let mut metadata_map = session.metadata.clone();
        metadata_map.remove(crate::domain::PUBLIC_AVATAR_METADATA_KEY);
        if session.actor_kind == UploadActorKind::User && session.purpose == MediaPurpose::Avatar {
            metadata_map.insert(
                crate::domain::PUBLIC_AVATAR_METADATA_KEY.into(),
                "true".into(),
            );
        }
        metadata_map.insert(STORAGE_BUCKET_METADATA_KEY.to_string(), bucket.to_string());
        metadata_map.insert(
            STORAGE_PATH_METADATA_KEY.to_string(),
            object_key.to_string(),
        );
        if let Some(fingerprint) = session.file_fingerprint.as_ref() {
            metadata_map
                .entry("file_fingerprint".to_string())
                .or_insert_with(|| fingerprint.clone());
        }
        if let Some(head_tail_sha256) = session.head_tail_sha256.as_ref() {
            metadata_map
                .entry("head_tail_sha256".to_string())
                .or_insert_with(|| head_tail_sha256.clone());
        }
        metadata_map
    }

    /// `(url, cdn_url)` for a direct upload; staff uploads get none since they are always signed.
    fn direct_upload_urls(&self, session: &UploadSession, object_key: &str) -> (String, String) {
        let direct_base = self.object_repo.as_ref().and_then(|repo| repo.base_url());
        let cdn_base = self.config.cdn_base_url.clone().or_else(|| {
            self.object_repo
                .as_ref()
                .and_then(|repo| repo.cdn_base_url())
        });
        let mut url = direct_base
            .map(|base| Self::build_full_url(&base, object_key))
            .unwrap_or_else(|| object_key.to_string());
        let mut cdn_url = Self::client_cdn_url(cdn_base, object_key);
        if session.actor_kind == UploadActorKind::Staff {
            url.clear();
            cdn_url.clear();
        }
        (url, cdn_url)
    }

    pub(super) async fn save_and_cache(
        &self,
        ctx: &Context,
        metadata: &MediaFileMetadata,
    ) -> Result<()> {
        if let Some(store) = &self.metadata_store {
            store
                .save_metadata(ctx, metadata)
                .await
                .map_err(|e| map_infra_error(e, ErrorCode::DatabaseError, "persist metadata"))?;
        }

        if let Some(cache) = &self.metadata_cache {
            cache.cache_metadata(ctx, metadata).await.ok();
        }

        Ok(())
    }

    /// 准备上传上下文数据（从上传文件描述提取并处理业务逻辑）
    ///
    /// 这是领域服务方法，负责把上传文件描述整理成领域模型所需的数据
    /// 返回包含所有数据的结构，调用者需要构建 UploadContext（因为 UploadContext 需要生命周期参数）
    pub fn prepare_upload_request_context<'a>(
        &self,
        metadata: &'a UploadFileSpec,
    ) -> UploadRequestContext<'a> {
        let file_id = Uuid::new_v4().to_string();

        let mut extra_metadata = metadata.metadata.clone();

        if !metadata.namespace.is_empty() {
            extra_metadata
                .entry("namespace".to_string())
                .or_insert_with(|| metadata.namespace.clone());
        }

        if !metadata.business_tag.is_empty() {
            extra_metadata
                .entry("business_tag".to_string())
                .or_insert_with(|| metadata.business_tag.clone());
        }

        let trace_id = if metadata.trace_id.is_empty() {
            None
        } else {
            Some(metadata.trace_id.as_str())
        };

        let namespace = if metadata.namespace.is_empty() {
            None
        } else {
            Some(metadata.namespace.as_str())
        };

        let business_tag = if metadata.business_tag.is_empty() {
            None
        } else {
            Some(metadata.business_tag.as_str())
        };

        let file_category = infer_file_category(
            Some(metadata.file_type.as_str()),
            metadata.mime_type.as_str(),
        );
        extra_metadata
            .entry(FILE_CATEGORY_METADATA_KEY.to_string())
            .or_insert_with(|| file_category.clone());

        (
            file_id,
            file_category,
            extra_metadata,
            trace_id,
            namespace,
            business_tag,
        )
    }

    /// 准备分片上传初始化（从上传文件描述构建 MultipartUploadInit）
    ///
    /// 这是领域服务方法，负责把上传文件描述整理成领域模型
    pub fn prepare_multipart_upload_init(
        &self,
        metadata: Option<&UploadFileSpec>,
        desired_chunk_size: i64,
    ) -> Result<MultipartUploadInit> {
        let metadata = metadata.ok_or_else(|| {
            flare_im_server_runtime::flare_err!(
                ErrorCode::InvalidParameter,
                "multipart metadata missing"
            )
        })?;

        let desired_chunk_size = if desired_chunk_size > 0 {
            desired_chunk_size
        } else {
            256 * 1024 // 默认 256KB，更适合 HTTP JSON 分片上传
        };

        let file_category = infer_file_category(
            Some(metadata.file_type.as_str()),
            metadata.mime_type.as_str(),
        );

        let mut metadata_map = metadata.metadata.clone();
        metadata_map
            .entry(FILE_CATEGORY_METADATA_KEY.to_string())
            .or_insert_with(|| file_category.clone());

        Ok(MultipartUploadInit {
            file_name: metadata.file_name.clone(),
            mime_type: metadata.mime_type.clone(),
            file_size: if metadata.file_size > 0 {
                Some(metadata.file_size)
            } else {
                None
            },
            file_type: metadata.file_type.clone(),
            chunk_size: desired_chunk_size,
            user_id: metadata.user_id.clone(),
            namespace: if metadata.namespace.is_empty() {
                None
            } else {
                Some(metadata.namespace.clone())
            },
            business_tag: if metadata.business_tag.is_empty() {
                None
            } else {
                Some(metadata.business_tag.clone())
            },
            trace_id: if metadata.trace_id.is_empty() {
                None
            } else {
                Some(metadata.trace_id.clone())
            },
            metadata: metadata_map,
        })
    }
}
