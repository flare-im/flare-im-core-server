//! 媒体资产：文件分类、访问地址、生命周期范围与引用。

use super::*;
use crate::domain::aggregate::require_tenant;

impl MediaService {
    pub(super) fn ensure_file_category(context: &mut UploadContext<'_>) -> String {
        if !context.file_category.is_empty() {
            return context.file_category.clone();
        }

        let hint = context
            .metadata
            .get("file_type")
            .map(|value| value.as_str())
            .or_else(|| {
                context
                    .metadata
                    .get(FILE_CATEGORY_METADATA_KEY)
                    .map(|value| value.as_str())
            });

        let category = infer_file_category(hint, context.mime_type);
        context.file_category = category.clone();
        category
    }

    pub(super) fn build_full_url(base: &str, path: &str) -> String {
        let trimmed_base = base.trim_end_matches('/');
        let trimmed_path = path.trim_start_matches('/');

        if trimmed_base.is_empty() {
            trimmed_path.to_string()
        } else if trimmed_path.is_empty() {
            trimmed_base.to_string()
        } else {
            format!("{}/{}", trimmed_base, trimmed_path)
        }
    }

    /// 用 CDN 基址拼回给客户端的地址；拼出来不是绝对 http(s) URL（基址为空、缺 scheme）
    /// 就当作没有 CDN，返回空串，调用方改用签名 URL。
    pub(super) fn client_cdn_url(base: Option<String>, object_key: &str) -> String {
        base.map(|base| Self::build_full_url(&base, object_key))
            .filter(|url| is_absolute_http_url(url))
            .unwrap_or_default()
    }

    pub(super) fn normalized_metadata_value<'a>(
        metadata: &'a HashMap<String, String>,
        keys: &[&str],
    ) -> Option<&'a str> {
        keys.iter()
            .find_map(|key| metadata.get(*key))
            .map(|value| value.trim())
            .filter(|value| !value.is_empty())
    }

    pub(super) fn is_message_lifecycle_value(value: &str) -> bool {
        matches!(
            value.trim().to_ascii_lowercase().as_str(),
            MESSAGE_MEDIA_LIFECYCLE_SCOPE | "messages" | "im_message" | "im-message"
        )
    }

    pub(super) fn is_message_lifecycle_context(context: &UploadContext<'_>) -> bool {
        let scope = Self::normalized_metadata_value(
            &context.metadata,
            &[
                MEDIA_LIFECYCLE_SCOPE_METADATA_KEY,
                "lifecycle_scope",
                "media_scope",
                "media_usage",
                "usage",
            ],
        );

        scope.map(Self::is_message_lifecycle_value).unwrap_or(false)
            || context
                .namespace
                .map(Self::is_message_lifecycle_value)
                .unwrap_or(false)
            || context
                .business_tag
                .map(Self::is_message_lifecycle_value)
                .unwrap_or(false)
            || context
                .metadata
                .get("namespace")
                .map(|value| Self::is_message_lifecycle_value(value))
                .unwrap_or(false)
            || context
                .metadata
                .get("business_tag")
                .map(|value| Self::is_message_lifecycle_value(value))
                .unwrap_or(false)
    }

    pub(super) fn is_message_managed_asset(metadata: &MediaFileMetadata) -> bool {
        let lifecycle = Self::normalized_metadata_value(
            &metadata.metadata,
            &[
                MEDIA_LIFECYCLE_SCOPE_METADATA_KEY,
                "lifecycle_scope",
                "media_scope",
                "media_usage",
                "usage",
            ],
        );

        lifecycle
            .map(Self::is_message_lifecycle_value)
            .unwrap_or(false)
            || metadata
                .metadata
                .get("namespace")
                .map(|value| Self::is_message_lifecycle_value(value))
                .unwrap_or(false)
            || metadata
                .metadata
                .get("business_tag")
                .map(|value| Self::is_message_lifecycle_value(value))
                .unwrap_or(false)
    }

    pub(super) fn stamp_lifecycle_scope(
        metadata: &mut HashMap<String, String>,
        message_managed: bool,
    ) {
        if message_managed {
            metadata.insert(
                MEDIA_LIFECYCLE_SCOPE_METADATA_KEY.to_string(),
                MESSAGE_MEDIA_LIFECYCLE_SCOPE.to_string(),
            );
        } else {
            metadata
                .entry(MEDIA_LIFECYCLE_SCOPE_METADATA_KEY.to_string())
                .or_insert_with(|| EXTERNAL_MEDIA_LIFECYCLE_SCOPE.to_string());
        }
    }

    pub(super) fn initial_lifecycle_state(
        message_managed: bool,
        has_reference_store: bool,
        orphan_grace_seconds: i64,
    ) -> (u64, MediaAssetStatus, Option<chrono::DateTime<Utc>>) {
        if message_managed && has_reference_store {
            (
                0,
                MediaAssetStatus::Pending,
                Some(Utc::now() + Duration::seconds(orphan_grace_seconds)),
            )
        } else {
            (1, MediaAssetStatus::Active, None)
        }
    }

    pub(super) fn apply_reference_lifecycle(
        metadata: &mut MediaFileMetadata,
        orphan_grace_seconds: i64,
    ) {
        if metadata.reference_count > 0 {
            metadata.status = MediaAssetStatus::Active;
            metadata.grace_expires_at = None;
        } else if Self::is_message_managed_asset(metadata) {
            metadata.status = MediaAssetStatus::Pending;
            metadata.grace_expires_at = Some(Utc::now() + Duration::seconds(orphan_grace_seconds));
        } else {
            metadata.status = MediaAssetStatus::Active;
            metadata.grace_expires_at = None;
        }
    }

    pub(super) fn can_reuse_hash_match(
        existing: &MediaFileMetadata,
        message_managed: bool,
    ) -> bool {
        message_managed || !Self::is_message_managed_asset(existing) || existing.reference_count > 0
    }

    pub(super) fn deterministic_reference_id(
        tenant_id: &str,
        file_id: &str,
        scope: &MediaReferenceScope,
    ) -> String {
        let mut hasher = Sha256::new();
        hasher.update(tenant_id.as_bytes());
        hasher.update(b"\0");
        hasher.update(file_id.as_bytes());
        hasher.update(b"\0");
        hasher.update(scope.namespace.as_bytes());
        hasher.update(b"\0");
        hasher.update(scope.owner_id.as_bytes());
        hasher.update(b"\0");
        if let Some(tag) = scope.business_tag.as_deref() {
            hasher.update(tag.as_bytes());
        }
        let digest = format!("{:x}", hasher.finalize());
        format!("ref_{}", &digest[..32])
    }

    pub(super) fn extract_reference_scope(
        &self,
        context: &UploadContext<'_>,
    ) -> Option<MediaReferenceScope> {
        if context.user_id.is_empty() || !Self::is_message_lifecycle_context(context) {
            return None;
        }

        let namespace = context
            .namespace
            .map(|value| value.to_string())
            .or_else(|| context.metadata.get("namespace").cloned())
            .unwrap_or_else(|| MESSAGE_MEDIA_LIFECYCLE_SCOPE.to_string());

        let business_tag = context
            .business_tag
            .map(|value| value.to_string())
            .or_else(|| context.metadata.get("business_tag").cloned())
            .or_else(|| Some(MESSAGE_MEDIA_LIFECYCLE_SCOPE.to_string()));

        Some(MediaReferenceScope {
            namespace,
            owner_id: context.user_id.to_string(),
            business_tag,
        })
    }

    pub(super) fn reference_payload_from_context(
        &self,
        context: &UploadContext<'_>,
    ) -> HashMap<String, String> {
        let mut payload = context.metadata.clone();
        if !context.user_id.is_empty() {
            payload
                .entry("owner_id".to_string())
                .or_insert_with(|| context.user_id.to_string());
        }
        if let Some(trace_id) = context.trace_id {
            payload
                .entry("trace_id".to_string())
                .or_insert_with(|| trace_id.to_string());
        }
        if let Some(namespace) = context.namespace {
            payload
                .entry("namespace".to_string())
                .or_insert_with(|| namespace.to_string());
        }
        if let Some(business_tag) = context.business_tag {
            payload
                .entry("business_tag".to_string())
                .or_insert_with(|| business_tag.to_string());
        }
        payload
    }

    pub(super) async fn ensure_reference(
        &self,
        ctx: &Context,
        metadata: &mut MediaFileMetadata,
        context: &UploadContext<'_>,
        scope: &MediaReferenceScope,
    ) -> Result<()> {
        let Some(reference_store) = &self.reference_store else {
            metadata.reference_count = metadata.reference_count.saturating_add(1);
            metadata.status = MediaAssetStatus::Active;
            metadata.grace_expires_at = None;
            self.save_and_cache(ctx, metadata).await?;
            return Ok(());
        };

        let reference = MediaReference {
            tenant_id: require_tenant(ctx)?.to_string(),
            reference_id: Self::deterministic_reference_id(
                require_tenant(ctx)?,
                &metadata.file_id,
                scope,
            ),
            file_id: metadata.file_id.clone(),
            namespace: scope.namespace.clone(),
            owner_id: scope.owner_id.clone(),
            business_tag: scope.business_tag.clone(),
            metadata: self.reference_payload_from_context(context),
            created_at: Utc::now(),
            expires_at: None,
        };

        if reference_store.create_reference(&reference).await? {
            metadata.reference_count = reference_store
                .count_references(ctx, &metadata.file_id)
                .await?;
        }

        Self::apply_reference_lifecycle(metadata, self.config.orphan_grace_seconds);

        self.save_and_cache(ctx, metadata).await?;

        Ok(())
    }
}
