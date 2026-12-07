//! 领域模型到 media gRPC 消息的出站转换。

use prost_types::Timestamp;

use crate::domain::MediaFileMetadata;
use crate::domain::MediaReference;

/// 将领域模型转换为 protobuf FileInfo
pub(in crate::interface::grpc) fn to_proto_file_info(
    metadata: &MediaFileMetadata,
) -> flare_im_core_protocol_grpc::media::FileInfo {
    let bucket = metadata
        .storage_bucket()
        .map(|s| s.to_string())
        .unwrap_or_default();
    let object_key = metadata
        .storage_path()
        .map(|s| s.to_string())
        .unwrap_or_default();

    flare_im_core_protocol_grpc::media::FileInfo {
        file_id: metadata.file_id.clone(),
        file_name: metadata.file_name.clone(),
        mime_type: metadata.mime_type.clone(),
        size: metadata.file_size,
        url: metadata.url.clone(),
        // 历史行的 cdn_url 可能是裸对象 key，不是绝对 http(s) 地址就不对外给。
        cdn_url: metadata.client_cdn_url().to_string(),
        metadata: metadata.metadata.clone(),
        created_at: Some(to_proto_timestamp(metadata.uploaded_at)),
        app: "".to_string(),
        reference_count: metadata.reference_count,
        status: metadata.status.as_str().to_string(),
        sha256: metadata.sha256.clone().unwrap_or_default(),
        md5: metadata.md5.clone().unwrap_or_default(),
        grace_expires_at: metadata.grace_expires_at.map(to_proto_timestamp),
        bucket,
        object_key,
        owner_kind: match metadata.owner_kind {
            crate::domain::MediaOwnerKind::User => 1,
            crate::domain::MediaOwnerKind::Application => 2,
        },
        purpose: match metadata.purpose {
            crate::domain::MediaPurpose::General => 0,
            crate::domain::MediaPurpose::Avatar => 1,
            crate::domain::MediaPurpose::Image => 2,
        },
    }
}

/// 将领域模型转换为 protobuf MediaReferenceInfo
pub(in crate::interface::grpc) fn to_proto_reference(
    reference: &MediaReference,
) -> flare_im_core_protocol_grpc::media::MediaReferenceInfo {
    flare_im_core_protocol_grpc::media::MediaReferenceInfo {
        reference_id: reference.reference_id.clone(),
        file_id: reference.file_id.clone(),
        namespace: reference.namespace.clone(),
        owner_id: reference.owner_id.clone(),
        business_tag: reference.business_tag.clone().unwrap_or_default(),
        metadata: reference.metadata.clone(),
        created_at: Some(to_proto_timestamp(reference.created_at)),
        expires_at: reference.expires_at.map(to_proto_timestamp),
    }
}

pub(in crate::interface::grpc) fn to_proto_timestamp(
    value: chrono::DateTime<chrono::Utc>,
) -> Timestamp {
    Timestamp {
        seconds: value.timestamp(),
        nanos: i32::try_from(value.timestamp_subsec_nanos()).unwrap_or(i32::MAX),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::{
        MediaFileMetadata, STORAGE_BUCKET_METADATA_KEY, STORAGE_PATH_METADATA_KEY,
    };

    #[test]
    fn test_to_proto_file_info_includes_storage_fields() {
        let mut metadata = MediaFileMetadata {
            file_id: "file-123".to_string(),
            storage_bucket: Some("test-bucket".to_string()),
            storage_path: Some("images/2025/01/01/file-123.png".to_string()),
            ..Default::default()
        };
        metadata.metadata.insert(
            STORAGE_BUCKET_METADATA_KEY.to_string(),
            "test-bucket".to_string(),
        );
        metadata.metadata.insert(
            STORAGE_PATH_METADATA_KEY.to_string(),
            "images/2025/01/01/file-123.png".to_string(),
        );

        let proto = to_proto_file_info(&metadata);
        assert_eq!(proto.bucket, "test-bucket");
        assert_eq!(proto.object_key, "images/2025/01/01/file-123.png");
    }

    /// 历史行的 cdn_url 是裸对象 key 时，FileInfo 不能把它当地址发出去；绝对地址照常带上。
    #[test]
    fn file_info_drops_a_bare_key_cdn_url_but_keeps_an_absolute_one() {
        let mut metadata = MediaFileMetadata {
            file_id: "file-123".to_string(),
            cdn_url: "app-a/media/documents/file-123.txt".to_string(),
            ..Default::default()
        };
        assert_eq!(to_proto_file_info(&metadata).cdn_url, "");

        metadata.cdn_url = "https://cdn.example.com/app-a/file-123.txt".to_string();
        assert_eq!(
            to_proto_file_info(&metadata).cdn_url,
            "https://cdn.example.com/app-a/file-123.txt"
        );
    }
}
