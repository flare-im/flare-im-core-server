use super::*;

/// `(bucket, region, storage_class, versioning_enabled, metadata)` returned by `describe_bucket`.
pub type BucketDescription = (String, String, String, bool, HashMap<String, String>);

/// `generate_upload_url` 生成的 key 在租户段之后使用的分类段，与正式上传的媒资分类分开。
const UPLOAD_URL_KEY_CATEGORY: &str = "uploads";

impl MediaService {
    #[instrument(skip(self, ctx, context), fields(
        request_id = %ctx.request_id(),
        trace_id = %ctx.trace_id(),
        file_id = context.file_id,
        file_name = context.file_name,
        file_size = context.file_size,
        user_id = context.user_id,
    ))]
    pub async fn store_media_file(
        &self,
        ctx: &Context,
        mut context: UploadContext<'_>,
    ) -> Result<MediaFileMetadata> {
        ctx.ensure_not_cancelled().map_err(map_context_error)?;
        let tenant_id = require_tenant(ctx)?;
        let owner_id = tenant::require_owner(ctx)?;
        if context.tenant_id != tenant_id || context.user_id != owner_id {
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::PermissionDenied,
                "upload identity does not match authenticated context"
            ));
        }
        let (purpose, message_managed) = self.prepare_user_upload(&mut context, tenant_id).await?;

        let sha256 = self.compute_sha256(context.payload);
        tracing::trace!(
            file_id = context.file_id,
            sha256 = &sha256,
            "计算文件SHA256哈希"
        );

        let scope = self.extract_reference_scope(&context);
        tracing::trace!(file_id = context.file_id, scope = ?scope, "提取引用范围");

        if let Some(existing) = self
            .reuse_hash_match(
                ctx,
                &context,
                &sha256,
                purpose,
                message_managed,
                scope.as_ref(),
            )
            .await?
        {
            return Ok(existing);
        }

        let digest = format!("{:x}", md5_compute(context.payload));
        tracing::trace!(
            file_id = context.file_id,
            md5 = %digest,
            "计算文件MD5哈希"
        );
        let md5 = Some(digest);

        let (url, cdn_url, storage_path, storage_bucket) =
            self.write_media_payload(&mut context).await?;

        tracing::trace!(
            file_id = context.file_id,
            url = &url,
            cdn_url = &cdn_url,
            "生成文件URL"
        );

        let (reference_count, status, grace_expires_at) = Self::initial_lifecycle_state(
            message_managed,
            self.reference_store.is_some(),
            self.config.orphan_grace_seconds,
        );

        let mut metadata = MediaFileMetadata {
            owner_id: Some(owner_id.to_string()),
            owner_kind: MediaOwnerKind::User,
            purpose,
            file_id: context.file_id.to_string(),
            file_name: context.file_name.to_string(),
            mime_type: context.mime_type.to_string(),
            file_size: context.file_size,
            url,
            cdn_url,
            md5,
            sha256: Some(sha256),
            metadata: context.metadata.clone(),
            uploaded_at: Utc::now(),
            reference_count,
            status,
            grace_expires_at,
            access_type: if purpose == MediaPurpose::Avatar {
                FileAccessType::Public
            } else {
                FileAccessType::Private
            },
            storage_bucket: storage_bucket.clone(),
            storage_path: storage_path.clone(),
        };

        tracing::trace!(file_id = context.file_id, "准备保存文件元数据");

        self.save_and_cache(ctx, &metadata)
            .await
            .map_err(|e| map_infra_error(e, ErrorCode::DatabaseError, "persist metadata"))?;

        tracing::trace!(file_id = context.file_id, "文件元数据已保存");
        self.usage
            .media_stored(tenant_id, usage_bytes(metadata.file_size));

        if let (Some(scope), Some(_)) = (scope, self.reference_store.as_ref()) {
            tracing::trace!(file_id = context.file_id, "为新文件创建引用");
            self.ensure_reference(ctx, &mut metadata, &context, &scope)
                .await?;
            tracing::trace!(file_id = context.file_id, "文件引用已创建");
        }

        tracing::trace!(file_id = context.file_id, "文件存储完成");
        Ok(metadata)
    }

    /// Resolves the upload purpose and stamps tenant, category and lifecycle metadata.
    /// Returns `(purpose, message_managed)`.
    async fn prepare_user_upload(
        &self,
        context: &mut UploadContext<'_>,
        tenant_id: &str,
    ) -> Result<(MediaPurpose, bool)> {
        let purpose =
            Self::user_upload_purpose(&context.metadata, context.namespace, context.business_tag)?;
        self.validate_public_avatar_payload(context, purpose)
            .await?;
        context
            .metadata
            .insert("tenant_id".to_string(), tenant_id.to_string());
        context.metadata.remove(STORAGE_BUCKET_METADATA_KEY);
        context.metadata.remove(STORAGE_PATH_METADATA_KEY);

        tracing::trace!(
            file_id = context.file_id,
            file_name = context.file_name,
            file_size = context.file_size,
            user_id = context.user_id,
            "开始存储媒体文件"
        );

        let category = Self::ensure_file_category(context);
        context
            .metadata
            .insert(FILE_CATEGORY_METADATA_KEY.to_string(), category);
        let message_managed = Self::is_message_lifecycle_context(context);
        Self::stamp_lifecycle_scope(&mut context.metadata, message_managed);
        Ok((purpose, message_managed))
    }

    /// Returns an existing same-hash asset the caller may reuse, or `None` to store a new copy.
    async fn reuse_hash_match(
        &self,
        ctx: &Context,
        context: &UploadContext<'_>,
        sha256: &str,
        purpose: MediaPurpose,
        message_managed: bool,
        scope: Option<&MediaReferenceScope>,
    ) -> Result<Option<MediaFileMetadata>> {
        // `prepare_user_upload` verified `user_id` equals the authenticated owner.
        let owner_id = context.user_id;
        let Some(store) = &self.metadata_store else {
            tracing::warn!(file_id = context.file_id, "未配置元数据存储");
            return Ok(None);
        };
        tracing::trace!(
            file_id = context.file_id,
            "检查数据库中是否已存在相同哈希的文件"
        );
        let Some(mut existing) = store.load_by_hash(ctx, sha256).await? else {
            tracing::trace!(
                file_id = context.file_id,
                sha256 = sha256,
                "数据库中未找到相同哈希的文件"
            );
            return Ok(None);
        };
        tracing::trace!(
            file_id = context.file_id,
            existing_file_id = existing.file_id,
            "发现已存在的文件，使用去重机制"
        );
        let category = context
            .metadata
            .get(FILE_CATEGORY_METADATA_KEY)
            .cloned()
            .unwrap_or_default();
        existing
            .metadata
            .entry(FILE_CATEGORY_METADATA_KEY.to_string())
            .or_insert(category);
        if !(Self::can_reuse_hash_match(&existing, message_managed)
            && existing.owner_id.as_deref() == Some(owner_id)
            && existing.owner_kind == MediaOwnerKind::User
            && existing.purpose == purpose
            && matches!(
                (existing.access_type, purpose),
                (FileAccessType::Public, MediaPurpose::Avatar)
                    | (FileAccessType::Private, MediaPurpose::General)
            ))
        {
            tracing::trace!(
                file_id = context.file_id,
                existing_file_id = existing.file_id,
                "跳过待归档消息媒体的跨生命周期哈希复用"
            );
            return Ok(None);
        }

        if let Some(scope) = scope {
            tracing::trace!(file_id = context.file_id, "为已存在的文件创建引用");
            self.ensure_reference(ctx, &mut existing, context, scope)
                .await?;
        } else {
            tracing::trace!(
                file_id = context.file_id,
                existing_file_id = existing.file_id,
                "复用非消息媒体去重结果，不变更引用生命周期"
            );
            if !Self::is_message_managed_asset(&existing) {
                existing.status = MediaAssetStatus::Active;
                existing.grace_expires_at = None;
                existing
                    .metadata
                    .entry(MEDIA_LIFECYCLE_SCOPE_METADATA_KEY.to_string())
                    .or_insert_with(|| EXTERNAL_MEDIA_LIFECYCLE_SCOPE.to_string());
                self.save_and_cache(ctx, &existing).await?;
            }
        }

        if let Some(cache) = &self.metadata_cache {
            cache.cache_metadata(ctx, &existing).await.ok();
        }

        tracing::trace!(
            file_id = context.file_id,
            existing_file_id = existing.file_id,
            "返回已存在的文件元数据"
        );
        Ok(Some(existing))
    }

    /// Writes the payload to object storage (falling back to local) and records the location
    /// in `context.metadata`. Returns `(url, cdn_url, storage_path, storage_bucket)`.
    async fn write_media_payload(
        &self,
        context: &mut UploadContext<'_>,
    ) -> Result<(String, String, Option<String>, Option<String>)> {
        let mut storage_bucket = self
            .object_repo
            .as_ref()
            .and_then(|repo| repo.bucket_name());

        let (url, cdn_url, storage_path) = if let Some(object_repo) = &self.object_repo {
            tracing::trace!(file_id = context.file_id, "使用对象存储存储文件");
            match object_repo.put_object(context).await {
                Ok(path) => {
                    tracing::trace!(
                        file_id = context.file_id,
                        object_path = &path,
                        "文件已存储到对象存储"
                    );
                    let primary_url = self.object_primary_url(object_repo, &path).await;
                    let cdn = self
                        .config
                        .cdn_base_url
                        .clone()
                        .or_else(|| object_repo.cdn_base_url());
                    let cdn_url = Self::client_cdn_url(cdn, &path);

                    (primary_url, cdn_url, Some(path))
                }
                Err(err) => {
                    tracing::error!(
                        file_id = context.file_id,
                        error = ?err,
                        "上传对象到媒体存储失败，尝试回退到本地存储"
                    );

                    if let Some(local_store) = &self.local_store {
                        let path = local_store.write(context).await?;
                        let base = local_store.base_url();
                        // 对象存储失败后已明确回退到本地文件系统，此时不能再继续返回对象存储 CDN，
                        // 否则客户端会拿到一条“本地文件已写入、但 URL 仍指向失效 bucket”的错误地址。
                        let cdn = base.clone();
                        storage_bucket = None;
                        (
                            base.map(|base| Self::build_full_url(&base, &path))
                                .unwrap_or_default(),
                            Self::client_cdn_url(cdn, &path),
                            Some(path),
                        )
                    } else {
                        return Err(err);
                    }
                }
            }
        } else if let Some(local_store) = &self.local_store {
            tracing::trace!(file_id = context.file_id, "使用本地存储存储文件");
            let path = local_store.write(context).await?;
            tracing::trace!(
                file_id = context.file_id,
                local_path = &path,
                "文件已存储到本地存储"
            );
            let base = local_store.base_url();
            let cdn = self.config.cdn_base_url.clone().or_else(|| base.clone());
            (
                base.map(|base| Self::build_full_url(&base, &path))
                    .unwrap_or_default(),
                Self::client_cdn_url(cdn, &path),
                Some(path),
            )
        } else {
            tracing::error!(file_id = context.file_id, "未配置媒体存储后端");
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::ConfigurationError,
                "no media storage backend configured"
            ));
        };

        if let Some(ref path) = storage_path {
            context
                .metadata
                .insert(STORAGE_PATH_METADATA_KEY.to_string(), path.clone());
        }
        if let Some(ref bucket) = storage_bucket {
            context
                .metadata
                .insert(STORAGE_BUCKET_METADATA_KEY.to_string(), bucket.clone());
        }
        Ok((url, cdn_url, storage_path, storage_bucket))
    }

    /// Primary URL for a freshly stored object: presigned when configured, else the direct link,
    /// else the bare object path.
    async fn object_primary_url(&self, object_repo: &ObjectRepositoryRef, path: &str) -> String {
        let direct_base = object_repo.base_url();
        let mut primary_url = String::new();

        if object_repo.use_presigned_urls() {
            match object_repo
                .presign_object(path, self.config.default_ttl)
                .await
            {
                Ok(value) => primary_url = value,
                Err(err) => {
                    tracing::error!(
                        object_path = path,
                        error = %err,
                        "生成预签名URL失败，回退到直链"
                    );
                    if let Some(base) = &direct_base {
                        primary_url = Self::build_full_url(base, path);
                    }
                }
            }
        } else if let Some(base) = &direct_base {
            primary_url = Self::build_full_url(base, path);
        }

        if primary_url.is_empty() {
            primary_url = path.to_string();
        }
        primary_url
    }

    #[instrument(skip(self, ctx))]
    pub async fn delete_media_file(&self, ctx: &Context, file_id: &str) -> Result<()> {
        let mut metadata = self.get_metadata(ctx, file_id).await?;
        Self::authorize_file_write(ctx, &metadata)?;

        if metadata.reference_count > 1 {
            if let Some(reference_store) = &self.reference_store {
                let _ = reference_store.delete_any_reference(ctx, file_id).await;
                let updated_count = reference_store
                    .count_references(ctx, file_id)
                    .await
                    .unwrap_or(metadata.reference_count.saturating_sub(1));
                metadata.reference_count = updated_count;
            } else {
                metadata.reference_count = metadata.reference_count.saturating_sub(1);
            }

            Self::apply_reference_lifecycle(&mut metadata, self.config.orphan_grace_seconds);

            self.save_and_cache(ctx, &metadata).await.map_err(|e| {
                map_infra_error(
                    e,
                    ErrorCode::DatabaseError,
                    "persist metadata reference update",
                )
            })?;

            return Ok(());
        }

        let storage_path = metadata
            .storage_path()
            .map(|s| s.to_string())
            .or_else(|| metadata.metadata.get(STORAGE_PATH_METADATA_KEY).cloned());

        if let Some(repo) = &self.object_repo {
            let target = storage_path.as_deref().unwrap_or(file_id);
            let _ = repo.delete_object(target).await;
        }
        // 对象删除失败也照样删元数据（见下），文件从此不再计入存量，用量与之一致。
        if let Ok(tenant) = require_tenant(ctx) {
            self.usage
                .media_removed(tenant, usage_bytes(metadata.file_size));
        }

        if let Some(local) = &self.local_store {
            let target = storage_path.as_deref().unwrap_or(file_id);
            let _ = local.delete(target).await;
        }

        if let Some(reference_store) = &self.reference_store {
            let _ = reference_store.delete_all_references(ctx, file_id).await;
        }

        if let Some(store) = &self.metadata_store {
            let _ = store.delete_metadata(ctx, file_id).await;
        }

        if let Some(cache) = &self.metadata_cache {
            let _ = cache.invalidate(ctx, file_id).await;
        }

        Ok(())
    }

    pub async fn get_metadata(&self, ctx: &Context, file_id: &str) -> Result<MediaFileMetadata> {
        let metadata = self.load_scoped_metadata(ctx, file_id).await?;
        self.authorize_file_read(ctx, &metadata).await?;
        Ok(metadata)
    }

    /// Presentation reads: an authenticated IM user may read media in its own
    /// application. Management/source reads keep `get_metadata`'s owner/grant
    /// checks, and non-user principals keep their existing read rules.
    pub async fn get_readable_metadata(
        &self,
        ctx: &Context,
        file_id: &str,
    ) -> Result<MediaFileMetadata> {
        let metadata = self.load_scoped_metadata(ctx, file_id).await?;
        if tenant::authenticated_user(ctx).is_none() {
            self.authorize_file_read(ctx, &metadata).await?;
        }
        Ok(metadata)
    }

    /// Internal tenant-scoped load. Every caller must independently authorize
    /// before returning metadata or generating an object URL.
    pub(super) async fn load_scoped_metadata(
        &self,
        ctx: &Context,
        file_id: &str,
    ) -> Result<MediaFileMetadata> {
        require_tenant(ctx)?;
        if let Some(cache) = &self.metadata_cache
            && let Some(metadata) = cache.get_cached_metadata(ctx, file_id).await?
        {
            return Ok(metadata);
        }

        if let Some(store) = &self.metadata_store
            && let Some(metadata) = store.load_metadata(ctx, file_id).await?
        {
            if let Some(cache) = &self.metadata_cache {
                cache.cache_metadata(ctx, &metadata).await.ok();
            }
            return Ok(metadata);
        }

        Err(flare_im_server_runtime::flare_err_details!(
            ErrorCode::MessageNotFound,
            "metadata not found",
            file_id.to_string()
        ))
    }

    pub async fn download_local_file(&self, ctx: &Context, file_id: &str) -> Result<Vec<u8>> {
        ctx.ensure_not_cancelled().map_err(map_context_error)?;

        let metadata = self.get_readable_metadata(ctx, file_id).await?;
        if metadata.storage_bucket().is_some() {
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::ConfigurationError,
                "file is stored in object storage, use generated url instead of local download"
            ));
        }

        let target = metadata.storage_path().unwrap_or(file_id);
        let local = self.local_store.as_ref().ok_or_else(|| {
            flare_im_server_runtime::flare_err!(
                ErrorCode::ConfigurationError,
                "local media store is not configured"
            )
        })?;

        let bytes = local.read(target).await?;
        if let Ok(tenant) = require_tenant(ctx) {
            self.usage
                .media_egress(tenant, u64::try_from(bytes.len()).unwrap_or(u64::MAX));
        }
        Ok(bytes)
    }

    #[instrument(skip(self, ctx), fields(
        request_id = %ctx.request_id(),
        trace_id = %ctx.trace_id(),
        file_id = %file_id,
    ))]
    pub async fn create_presigned_url(
        &self,
        ctx: &Context,
        file_id: &str,
        expires_in: i64,
    ) -> Result<PresignedUrl> {
        ctx.ensure_not_cancelled().map_err(map_context_error)?;
        let metadata = self.get_readable_metadata(ctx, file_id).await?;
        self.presign_authorized_metadata(ctx, &metadata, expires_in)
            .await
    }

    pub(super) async fn presign_authorized_metadata(
        &self,
        ctx: &Context,
        metadata: &MediaFileMetadata,
        expires_in: i64,
    ) -> Result<PresignedUrl> {
        ctx.ensure_not_cancelled().map_err(map_context_error)?;
        let tenant = require_tenant(ctx)?;
        if metadata.owner_kind == MediaOwnerKind::Application {
            return self
                .presign_application_asset(ctx, tenant, metadata, expires_in)
                .await;
        }
        let expires_in = if expires_in > 0 {
            expires_in
        } else {
            self.config.default_ttl
        };
        let expires_at = Utc::now() + Duration::seconds(expires_in);

        let object_path = metadata
            .storage_path()
            .map(|s| s.to_string())
            .unwrap_or_else(|| metadata.file_id.clone());

        let stored_in_object_store = metadata.storage_bucket().is_some();

        let (url, cdn_url) = self
            .stored_object_urls(metadata, &object_path, expires_in, stored_in_object_store)
            .await;
        let (url, final_cdn_url) =
            self.fallback_object_urls(metadata, &object_path, stored_in_object_store, url, cdn_url);
        // CDN 地址是给客户端（以及 `/files/{id}` 的 307）直接用的，拼不出绝对地址就不给，
        // 调用方回退到 `url`（私有对象即签名 URL）。
        let final_cdn_url = if is_absolute_http_url(&final_cdn_url) {
            final_cdn_url
        } else {
            String::new()
        };
        // 对象存储里的文件按签名计出口（对象大小）：字节由对象存储或 CDN 直接下发，签一次可能
        // 下多次或不下，这是 Media 能给出的估计。本地文件的字节经 `download_local_file` 读出，
        // 在那里按实际字节计，这里再计就重复了。
        if stored_in_object_store {
            self.usage
                .media_egress(tenant, usage_bytes(metadata.file_size));
        }

        Ok(PresignedUrl {
            url,
            cdn_url: final_cdn_url,
            expires_at,
        })
    }

    async fn presign_application_asset(
        &self,
        ctx: &Context,
        tenant: &str,
        metadata: &MediaFileMetadata,
        expires_in: i64,
    ) -> Result<PresignedUrl> {
        // Application assets are always signed; storage/CDN paths must never escape on failure.
        let ttl_cap = if tenant::authenticated_user(ctx).is_some() {
            3600
        } else {
            300
        };
        let ttl = if expires_in > 0 {
            expires_in.min(ttl_cap)
        } else {
            ttl_cap
        };
        let repository = self.object_repo.as_ref().ok_or_else(|| {
            flare_im_server_runtime::flare_err!(
                ErrorCode::ConfigurationError,
                "application media storage required"
            )
        })?;
        let path = metadata.storage_path().ok_or_else(|| {
            flare_im_server_runtime::flare_err!(
                ErrorCode::ConfigurationError,
                "application media storage path missing"
            )
        })?;
        let url = repository.presign_object(path, ttl).await?;
        if !is_absolute_http_url(&url) {
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::ServiceUnavailable,
                "signed application media URL unavailable"
            ));
        }
        self.usage
            .media_egress(tenant, usage_bytes(metadata.file_size));
        Ok(PresignedUrl {
            url,
            cdn_url: String::new(),
            expires_at: Utc::now() + Duration::seconds(ttl),
        })
    }

    /// `(url, cdn_url)` from the backend that holds the object, signing private objects.
    async fn stored_object_urls(
        &self,
        metadata: &MediaFileMetadata,
        object_path: &str,
        expires_in: i64,
        stored_in_object_store: bool,
    ) -> (String, String) {
        let file_id = metadata.file_id.as_str();
        let mut url = metadata.url.clone();
        // 历史行里的 cdn_url 可能是空基址拼出的裸 key，只接受绝对 http(s) 地址。
        let mut cdn_url = metadata.client_cdn_url().to_string();

        if stored_in_object_store {
            if let Some(repo) = &self.object_repo {
                match metadata.access_type {
                    FileAccessType::Public => {
                        if url.is_empty()
                            && let Some(base) = repo.base_url()
                        {
                            url = Self::build_full_url(&base, object_path);
                        }
                        if cdn_url.is_empty()
                            && let Some(cdn_base) = self
                                .config
                                .cdn_base_url
                                .clone()
                                .or_else(|| repo.cdn_base_url())
                        {
                            cdn_url = Self::build_full_url(&cdn_base, object_path);
                        }
                    }
                    FileAccessType::Private => {
                        if repo.use_presigned_urls() {
                            match repo.presign_object(object_path, expires_in).await {
                                Ok(presigned) => url = presigned,
                                Err(err) => {
                                    tracing::error!(file_id = file_id, error = %err, "生成预签名URL失败，回退到直链");
                                    if let Some(base) = repo.base_url() {
                                        url = Self::build_full_url(&base, object_path);
                                    }
                                }
                            }
                        } else if let Some(base) = repo.base_url() {
                            url = Self::build_full_url(&base, object_path);
                        }

                        if cdn_url.is_empty()
                            && let Some(cdn_base) = self
                                .config
                                .cdn_base_url
                                .clone()
                                .or_else(|| repo.cdn_base_url())
                        {
                            cdn_url = Self::build_full_url(&cdn_base, object_path);
                        }
                    }
                }
            }
        } else if let Some(base) = self.local_store.as_ref().and_then(|store| store.base_url()) {
            if url.is_empty() {
                url = Self::build_full_url(&base, object_path);
            }
            if cdn_url.is_empty() {
                cdn_url = Self::build_full_url(&base, object_path);
            }
        }
        (url, cdn_url)
    }

    /// Fills whichever of `(url, cdn_url)` is still empty from the configured base URLs.
    fn fallback_object_urls(
        &self,
        metadata: &MediaFileMetadata,
        object_path: &str,
        stored_in_object_store: bool,
        mut url: String,
        mut cdn_url: String,
    ) -> (String, String) {
        if url.is_empty() {
            if stored_in_object_store {
                if let Some(base) = self.object_repo.as_ref().and_then(|repo| repo.base_url()) {
                    url = Self::build_full_url(&base, object_path);
                }
            } else if let Some(base) = self.local_store.as_ref().and_then(|store| store.base_url())
            {
                url = Self::build_full_url(&base, object_path);
            }
        }
        if url.is_empty() {
            url = metadata.url.clone();
        }
        if url.is_empty() {
            url = object_path.to_string();
        }

        if cdn_url.is_empty() {
            if stored_in_object_store {
                if let Some(base) = self.config.cdn_base_url.clone() {
                    cdn_url = Self::build_full_url(&base, object_path);
                }
            } else if let Some(base) = self.local_store.as_ref().and_then(|store| store.base_url())
            {
                cdn_url = Self::build_full_url(&base, object_path);
            }
        }
        let final_cdn_url = if cdn_url.is_empty() {
            if stored_in_object_store {
                if let Some(base) = self.config.cdn_base_url.clone() {
                    Self::build_full_url(&base, object_path)
                } else {
                    String::new()
                }
            } else if let Some(base) = self.local_store.as_ref().and_then(|store| store.base_url())
            {
                Self::build_full_url(&base, object_path)
            } else {
                String::new()
            }
        } else {
            cdn_url
        };
        (url, final_cdn_url)
    }

    /// `POST /api/v1/medias/upload-url`：给出调用方租户下的一个对象位置。
    ///
    /// 这个接口不建上传会话、不落元数据，按它写入的对象永远拿不到 file_id；SDK 与客户端的
    /// 真实上传都走 direct upload（`/uploads/*`，带会话、签名与完成校验）。所以这里只保证
    /// 位置属于调用方租户：key 由服务端生成且首段是租户，调用方指定的 key 或别的桶一律拒绝。
    /// 地址刻意不签名：签了就多出一个不登记、不计量、没人回收的写入口。
    pub fn generate_upload_url(
        &self,
        ctx: &Context,
        bucket: Option<&str>,
        object_key: Option<&str>,
    ) -> Result<(String, String)> {
        let tenant_id = require_tenant(ctx)?;
        if object_key.is_some_and(|key| !key.trim().is_empty()) {
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::InvalidParameter,
                "object_key is assigned by the media service"
            ));
        }
        let resolved_bucket = self
            .object_repo
            .as_ref()
            .and_then(|repo| repo.bucket_name())
            .unwrap_or_else(|| "media".to_string());
        if bucket.is_some_and(|requested| {
            let requested = requested.trim();
            !requested.is_empty() && requested != resolved_bucket
        }) {
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::PermissionDenied,
                "bucket is outside this media service"
            ));
        }

        let object_name = Uuid::new_v4().to_string();
        let resolved_key = match self.object_repo.as_ref() {
            Some(repo) => {
                repo.build_object_key_for(tenant_id, &object_name, "", UPLOAD_URL_KEY_CATEGORY)
            }
            None => format!(
                "{}/{UPLOAD_URL_KEY_CATEGORY}/{object_name}",
                crate::domain::model::tenant_storage_segment(tenant_id)
            ),
        };

        let upload_url = if let Some(base) =
            self.object_repo.as_ref().and_then(|repo| repo.base_url())
        {
            Self::build_full_url(&base, &resolved_key)
        } else if let Some(base) = self.local_store.as_ref().and_then(|store| store.base_url()) {
            Self::build_full_url(&base, &resolved_key)
        } else {
            format!("/{}/{}", resolved_bucket, resolved_key)
        };

        Ok((upload_url, resolved_key))
    }

    pub async fn list_objects(
        &self,
        ctx: &Context,
        bucket: &str,
        prefix: &str,
        after: &str,
        limit: u32,
    ) -> Result<(Vec<MediaFileMetadata>, bool)> {
        let app = require_tenant(ctx)?;
        self.describe_bucket(ctx, Some(bucket))?;
        if prefix.len() > 1024
            || after.len() > 256
            || prefix.starts_with('/')
            || prefix.split('/').any(|p| p == "." || p == "..")
            || prefix
                .chars()
                .chain(after.chars())
                .any(|c| c.is_control() || c == '\\')
            || !(1..=200).contains(&limit)
        {
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::InvalidParameter,
                "invalid media inventory query"
            ));
        }
        let store = self.metadata_store.as_ref().ok_or_else(|| {
            flare_im_server_runtime::flare_err!(
                ErrorCode::ServiceUnavailable,
                "media index unavailable"
            )
        })?;
        let full_prefix = format!(
            "{}/{}",
            crate::domain::model::tenant_storage_segment(app),
            prefix
        );
        let mut rows = store
            .list_registered(ctx, &full_prefix, after, limit + 1)
            .await?;
        let more = rows.len() > limit as usize;
        rows.truncate(limit as usize);
        Ok((rows, more))
    }

    pub async fn set_object_acl(
        &self,
        ctx: &Context,
        file_id: &str,
        mut users: Vec<String>,
    ) -> Result<()> {
        require_tenant(ctx)?;
        if file_id.is_empty()
            || file_id.len() > 256
            || users.len() > 128
            || users.iter().any(|u| {
                u.is_empty()
                    || u.len() > 256
                    || u.trim() != u
                    || u == "*"
                    || u.chars().any(char::is_control)
            })
        {
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::InvalidParameter,
                "invalid media read grant"
            ));
        }
        users.sort();
        if users.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::InvalidParameter,
                "duplicate media read grant"
            ));
        }
        let store = self.metadata_store.as_ref().ok_or_else(|| {
            flare_im_server_runtime::flare_err!(
                ErrorCode::ServiceUnavailable,
                "media grants unavailable"
            )
        })?;
        store.replace_read_grants(ctx, file_id, &users).await
    }

    pub fn describe_bucket(
        &self,
        ctx: &Context,
        bucket: Option<&str>,
    ) -> Result<BucketDescription> {
        let tenant_id = require_tenant(ctx)?;
        let resolved_bucket = self
            .object_repo
            .as_ref()
            .and_then(|repo| repo.bucket_name())
            .unwrap_or_else(|| "media".to_string());
        if bucket.is_some_and(|requested| !requested.is_empty() && requested != resolved_bucket) {
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::PermissionDenied,
                "bucket is outside this media service"
            ));
        }
        let storage_class = self
            .object_repo
            .as_ref()
            .and_then(|repo| repo.storage_provider())
            .unwrap_or_else(|| {
                if self.local_store.is_some() {
                    "filesystem".to_string()
                } else {
                    "unknown".to_string()
                }
            });
        let mut metadata = HashMap::new();
        metadata.insert("provider".to_string(), storage_class.clone());
        metadata.insert(
            "tenant_prefix".to_string(),
            format!(
                "{}/",
                crate::domain::model::tenant_storage_segment(tenant_id)
            ),
        );
        if let Some(base_url) = self.object_repo.as_ref().and_then(|repo| repo.base_url()) {
            metadata.insert("base_url".to_string(), base_url);
        } else if let Some(base_url) = self.local_store.as_ref().and_then(|store| store.base_url())
        {
            metadata.insert("base_url".to_string(), base_url);
        }

        Ok((
            resolved_bucket,
            "us-east-1".to_string(),
            storage_class,
            false,
            metadata,
        ))
    }
}
