use super::*;

impl MediaService {
    pub async fn list_objects(
        &self,
        ctx: &Context,
        bucket: &str,
        prefix: &str,
        after: &str,
        limit: u32,
    ) -> Result<(Vec<MediaFileMetadata>, bool)> {
        let app = require_app(ctx)?;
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
        let full_prefix = format!("{}/{}", crate::domain::app_storage_segment(app), prefix);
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
        users: Vec<String>,
    ) -> Result<()> {
        self.replace_read_grants(ctx, file_id, users, None).await
    }

    pub(in crate::application::handlers::command::media_service) async fn replace_read_grants(
        &self,
        ctx: &Context,
        file_id: &str,
        mut users: Vec<String>,
        staff: Option<&crate::domain::StaffMediaCommand>,
    ) -> Result<()> {
        require_app(ctx)?;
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
        match staff {
            Some(command) => {
                store
                    .replace_staff_read_grants(ctx, file_id, &users, command)
                    .await
            }
            None => store.replace_read_grants(ctx, file_id, &users).await,
        }
    }

    pub fn describe_bucket(
        &self,
        ctx: &Context,
        bucket: Option<&str>,
    ) -> Result<BucketDescription> {
        let app_id = require_app(ctx)?;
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
            "app_prefix".to_string(),
            format!("{}/", crate::domain::app_storage_segment(app_id)),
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
