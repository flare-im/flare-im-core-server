use std::time::Duration;

use aws_sdk_s3::{
    Client,
    config::{BehaviorVersion, Credentials, Region},
    presigning::PresigningConfig,
};
use flare_im_server_runtime::config::ObjectStorageResource;

use crate::domain::ports::plugin_package::{
    PackageError, PackageReference, PackageStaging, PackageUpload, UPLOAD_TTL_SECONDS,
};

const CONTENT_TYPE: &str = "application/vnd.flare.fpkg";

pub struct S3PackageStaging {
    bucket: String,
    client: Client,
    signing_client: Client,
}

impl S3PackageStaging {
    pub async fn new(resource: &ObjectStorageResource, public_endpoint: Option<&str>) -> Self {
        let region = Region::new(
            resource
                .region
                .clone()
                .unwrap_or_else(|| "us-east-1".into()),
        );
        let shared = aws_config::defaults(BehaviorVersion::latest())
            .region(region)
            .credentials_provider(Credentials::new(
                resource.access_key.expose(),
                resource.secret_key.expose(),
                None,
                None,
                "package-staging",
            ))
            .load()
            .await;
        let client_at = |endpoint: &str| {
            Client::from_conf(
                aws_sdk_s3::config::Builder::from(&shared)
                    .endpoint_url(endpoint)
                    .force_path_style(resource.path_style)
                    .build(),
            )
        };
        Self {
            bucket: resource.bucket.clone(),
            client: client_at(resource.endpoint.as_str()),
            signing_client: client_at(public_endpoint.unwrap_or(resource.endpoint.as_str())),
        }
    }

    fn key(reference: &PackageReference) -> String {
        Self::key_of(reference.sha256())
    }

    fn key_of(sha256: &str) -> String {
        format!("plugin-packages/{sha256}")
    }
}

#[async_trait::async_trait]
impl PackageStaging for S3PackageStaging {
    async fn prepare(&self, reference: &PackageReference) -> Result<PackageUpload, PackageError> {
        let config =
            PresigningConfig::expires_in(Duration::from_secs(u64::from(UPLOAD_TTL_SECONDS)))
                .map_err(|_| PackageError::Unavailable)?;
        let signed = self
            .signing_client
            .put_object()
            .bucket(&self.bucket)
            .key(Self::key(reference))
            .content_type(CONTENT_TYPE)
            .content_length(i64::from(reference.size_bytes()))
            .presigned(config)
            .await
            .map_err(|_| PackageError::Unavailable)?;
        let headers = signed
            .headers()
            .filter(|(name, _)| {
                !name.eq_ignore_ascii_case("host") && !name.eq_ignore_ascii_case("content-length")
            })
            .map(|(name, value)| (name.to_owned(), value.to_owned()))
            .collect();
        Ok(PackageUpload {
            url: signed.uri().to_string(),
            headers,
        })
    }

    async fn download_url(&self, sha256: &str) -> Result<String, PackageError> {
        let config =
            PresigningConfig::expires_in(Duration::from_secs(u64::from(UPLOAD_TTL_SECONDS)))
                .map_err(|_| PackageError::Unavailable)?;
        let signed = self
            .signing_client
            .get_object()
            .bucket(&self.bucket)
            .key(Self::key_of(sha256))
            .presigned(config)
            .await
            .map_err(|_| PackageError::Unavailable)?;
        Ok(signed.uri().to_string())
    }

    async fn read(&self, reference: &PackageReference) -> Result<Vec<u8>, PackageError> {
        let object = self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(Self::key(reference))
            .send()
            .await
            .map_err(|error| {
                if error
                    .as_service_error()
                    .is_some_and(|error| error.is_no_such_key())
                {
                    PackageError::Missing
                } else {
                    PackageError::Unavailable
                }
            })?;
        if object.content_length() != Some(i64::from(reference.size_bytes())) {
            return Err(PackageError::ContentMismatch);
        }
        let mut body = object.body;
        let limit = reference.size_bytes() as usize;
        let mut bytes = Vec::with_capacity(limit);
        while let Some(chunk) = body
            .try_next()
            .await
            .map_err(|_| PackageError::Unavailable)?
        {
            if chunk.len() > limit - bytes.len() {
                return Err(PackageError::ContentMismatch);
            }
            bytes.extend_from_slice(&chunk);
        }
        if bytes.len() != limit {
            return Err(PackageError::ContentMismatch);
        }
        Ok(bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::{Digest, Sha256};

    #[tokio::test]
    #[ignore = "requires a disposable S3-compatible fixture at FLARE_TEST_PACKAGE_STAGING_ENDPOINT"]
    async fn signed_put_can_be_read_by_reference_from_storage() {
        let endpoint = std::env::var("FLARE_TEST_PACKAGE_STAGING_ENDPOINT").unwrap();
        let client = Client::from_conf(
            aws_sdk_s3::config::Builder::new()
                .behavior_version(BehaviorVersion::latest())
                .region(Region::new("us-east-1"))
                .credentials_provider(Credentials::new(
                    "flare-fpkg-test",
                    "flare-fpkg-test-key",
                    None,
                    None,
                    "fixture",
                ))
                .endpoint_url(endpoint)
                .force_path_style(true)
                .build(),
        );
        let bucket = format!("package-{}", uuid::Uuid::new_v4().simple());
        client.create_bucket().bucket(&bucket).send().await.unwrap();
        let stage = S3PackageStaging {
            bucket,
            client: client.clone(),
            signing_client: client,
        };
        let bytes = b"bounded package bytes";
        let digest = hex::encode(Sha256::digest(bytes));
        let reference = PackageReference::new(digest.clone(), bytes.len() as u32).unwrap();
        assert_eq!(stage.read(&reference).await, Err(PackageError::Missing));
        let upload = stage.prepare(&reference).await.unwrap();
        let http = reqwest::Client::new();
        let mut request = http.put(upload.url).body(bytes.as_slice());
        for (header, value) in upload.headers {
            request = request.header(header, value);
        }
        assert!(request.send().await.unwrap().status().is_success());
        assert_eq!(stage.read(&reference).await.unwrap(), bytes);
        let wrong_length = PackageReference::new(digest, bytes.len() as u32 + 1).unwrap();
        assert_eq!(
            stage.read(&wrong_length).await,
            Err(PackageError::ContentMismatch)
        );
    }
}
