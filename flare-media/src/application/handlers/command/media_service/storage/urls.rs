use super::*;

impl MediaService {
    pub(super) async fn presign_private_asset(
        &self,
        ctx: &Context,
        app: &str,
        metadata: &MediaFileMetadata,
        expires_in: i64,
    ) -> Result<PresignedUrl> {
        // Protected images are always signed; storage/CDN paths must never escape on failure.
        let ttl_cap = if authenticated_user(ctx).is_some() {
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
        let now = Utc::now();
        let url = repository.presign_object(path, ttl).await?;
        if !is_absolute_http_url(&url) || metadata.is_user_image() && !url.starts_with("https://") {
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::ServiceUnavailable,
                "signed application media URL unavailable"
            ));
        }
        self.usage
            .media_egress(app, usage_bytes(metadata.file_size));
        Ok(PresignedUrl {
            url,
            cdn_url: String::new(),
            expires_at: signed_url_expiry(now, ttl),
        })
    }

    /// `(url, cdn_url)` from the backend that holds the object, signing private objects.
    pub(super) async fn stored_object_urls(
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
    pub(super) fn fallback_object_urls(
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
}
