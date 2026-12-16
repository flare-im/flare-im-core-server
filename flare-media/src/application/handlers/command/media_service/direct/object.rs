use super::*;

pub(super) fn direct_upload_object_key(
    object_repo: &ObjectRepositoryRef,
    metadata: &UploadFileSpec,
    app_id: &str,
    file_id: &str,
    file_category: &str,
    actor: UploadActorKind,
    purpose: MediaPurpose,
) -> String {
    let key = object_repo.build_object_key_for(app_id, file_id, &metadata.file_name, file_category);
    // Every avatar, a user's or one staff set for the application, is a public object.
    let key = if purpose == MediaPurpose::Avatar {
        format!("{}/{key}", crate::domain::PUBLIC_AVATAR_OBJECT_PREFIX)
    } else {
        key
    };
    if actor == UploadActorKind::Staff || purpose != MediaPurpose::General {
        format!("staging/{key}")
    } else {
        key
    }
}

pub(super) fn direct_upload_metadata(
    metadata: &UploadFileSpec,
    app_id: &str,
    file_category: &str,
) -> std::collections::HashMap<String, String> {
    let mut pairs = metadata.metadata.clone();
    pairs.insert("app_id".to_owned(), app_id.to_owned());
    pairs
        .entry(FILE_CATEGORY_METADATA_KEY.to_owned())
        .or_insert_with(|| file_category.to_owned());
    pairs
}

pub(super) fn non_empty(value: &str) -> Option<String> {
    if value.is_empty() {
        None
    } else {
        Some(value.to_string())
    }
}
