use super::*;
use crate::domain::ports::VariantStore;
use crate::domain::{MediaFileMetadata, image_variant::*};
use flare_im_core_contracts::media_response::MediaResponseHeaders;

#[cfg(test)]
mod tests;

fn key(source: &Source) -> String {
    format!("private-image-variants/{RECIPE}/{}.png", source.digest)
}

fn revision(version: Option<&str>, tag: Option<&str>) -> Result<Revision> {
    if let Some(id) = version.filter(|id| !id.trim().is_empty() && *id != "null") {
        return Ok(Revision::Version(id.into()));
    }
    let tag = tag
        .filter(|tag| {
            tag.len() > 2
                && tag.starts_with('"')
                && tag.ends_with('"')
                && tag[1..tag.len() - 1]
                    .bytes()
                    .all(|b| b.is_ascii_graphic() && b != b'"')
        })
        .ok_or_else(unavailable)?;
    Ok(Revision::StrongTag(tag.into()))
}

fn length(value: Option<i64>) -> Result<u64> {
    value
        .and_then(|n| n.try_into().ok())
        .ok_or_else(unavailable)
}

#[async_trait::async_trait]
impl VariantStore for S3ObjectStore {
    async fn source(&self, app: &str, file: &MediaFileMetadata) -> Result<Source> {
        let endpoint = self.variant_endpoint.as_deref().ok_or_else(unavailable)?;
        let path = file.storage_path.as_deref().ok_or_else(unavailable)?;
        if file.storage_bucket.as_deref() != Some(&self.bucket)
            || !path.starts_with(&format!("{}/", crate::domain::app_storage_segment(app)))
            || path
                .split('/')
                .any(|segment| matches!(segment, "" | "." | ".."))
        {
            return Err(unavailable());
        }
        if file.file_size > SOURCE_LIMIT as i64 {
            return Err(over_limit());
        }
        let head = self
            .client
            .head_object()
            .bucket(&self.bucket)
            .key(path)
            .send()
            .await
            .map_err(|_| unavailable())?;
        Source::new(
            app,
            file,
            endpoint,
            revision(head.version_id(), head.e_tag())?,
            length(head.content_length())?,
        )
    }

    async fn read(&self, source: &Source) -> Result<Vec<u8>> {
        let get = self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(&source.path);
        let object = match &source.revision {
            Revision::Version(v) => get.version_id(v),
            Revision::StrongTag(tag) => get.if_match(tag),
        }
        .send()
        .await
        .map_err(|_| unavailable())?;
        if source.size > SOURCE_LIMIT
            || length(object.content_length())? != source.size
            || revision(object.version_id(), object.e_tag())? != source.revision
        {
            return Err(unavailable());
        }
        let mut data = Vec::with_capacity(source.size as usize + 1);
        object
            .body
            .into_async_read()
            .take(source.size + 1)
            .read_to_end(&mut data)
            .await
            .map_err(|_| unavailable())?;
        if data.len() as u64 != source.size {
            return Err(unavailable());
        }
        Ok(data)
    }

    async fn inspect(&self, source: &Source) -> Result<Option<Details>> {
        let head = match self
            .client
            .head_object()
            .bucket(&self.bucket)
            .key(key(source))
            .send()
            .await
        {
            Ok(head) => head,
            Err(e) if e.as_service_error().is_some_and(|e| e.is_not_found()) => return Ok(None),
            Err(_) => return Err(unavailable()),
        };
        let meta = head.metadata().ok_or_else(unavailable)?;
        if head.content_type() != Some("image/png")
            || head.cache_control() != Some("no-store")
            || meta.get("source") != Some(&source.digest)
            || meta.get("recipe").map(String::as_str) != Some(RECIPE)
        {
            return Err(unavailable());
        }
        let number = |key: &str| {
            meta.get(key)
                .and_then(|s| s.parse::<u32>().ok())
                .ok_or_else(unavailable)
        };
        let details = Details {
            source_width: number("source-width")?,
            source_height: number("source-height")?,
            width: number("width")?,
            height: number("height")?,
            size: length(head.content_length())?,
        };
        details.validate().map_err(|_| unavailable())?;
        Ok(Some(details))
    }

    async fn publish(&self, source: &Source, output: Rendered) -> Result<()> {
        let d = output.details;
        let put = self
            .client
            .put_object()
            .bucket(&self.bucket)
            .key(key(source))
            .content_type("image/png")
            .cache_control("no-store")
            .if_none_match("*")
            .metadata("recipe", RECIPE)
            .metadata("source", &source.digest)
            .metadata("source-width", d.source_width.to_string())
            .metadata("source-height", d.source_height.to_string())
            .metadata("width", d.width.to_string())
            .metadata("height", d.height.to_string())
            .body(ByteStream::from(output.png))
            .send()
            .await;
        match put {
            Ok(_) => Ok(()),
            Err(e) if e.raw_response().is_some_and(|r| r.status().as_u16() == 412) => {
                self.inspect(source).await?.ok_or_else(unavailable)?;
                Ok(())
            }
            Err(_) => Err(unavailable()),
        }
    }

    async fn sign(
        &self,
        source: &Source,
        details: Details,
        authorized_until: chrono::DateTime<Utc>,
    ) -> Result<Ticket> {
        // S3 signs whole Unix seconds. Use the same instant and lifetime for
        // the URL and its response, without rounding a near-expired grant up.
        let start = Utc::now().timestamp();
        let ttl = (authorized_until.timestamp() - start).min(60);
        if ttl <= 0 {
            return Err(denied());
        }
        let now = chrono::DateTime::from_timestamp(start, 0).ok_or_else(unavailable)?;
        let expires_at = now + chrono::Duration::seconds(ttl);
        let headers = MediaResponseHeaders {
            cache_control: Some("no-store".into()),
            ..Default::default()
        };
        let url = self
            .presign_get_from(&key(source), ttl, &headers, now)
            .await?;
        if Utc::now() >= expires_at {
            return Err(denied());
        }
        if !url.starts_with("https://") || !crate::domain::is_absolute_http_url(&url) {
            return Err(unavailable());
        }
        Ok(Ticket {
            details,
            url,
            expires_at,
        })
    }
}
