//! 控制台发布的推送通道状态文件（`flare.mobile-push-status/v1`）：哪些应用的哪些通道已启用且已发布，
//! 不含任何秘密。文件小、请求也少，每次现读不缓存。不配置、读不出、schema 不对、过期一律算不可投递。

use std::path::{Path, PathBuf};
use std::sync::Mutex;

use serde::Deserialize;

use crate::domain::ports::PushChannelStatusPort;

const SCHEMA: &str = "flare.mobile-push-status/v1";
/// 控制台最多发布 1024 个应用、每个 3 个通道，远小于这个上限。
const MAX_BYTES: usize = 1 << 20;

#[derive(Deserialize)]
struct Document {
    schema: String,
    valid_until_ms: i64,
    applications: Vec<Application>,
}

#[derive(Deserialize)]
struct Application {
    app_id: String,
    providers: Vec<String>,
}

/// 文件此刻的状态；变了才记一行日志。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FileState {
    Current,
    Unreadable,
    WrongSchema,
    Expired,
}

pub struct PushStatusFile {
    path: Option<PathBuf>,
    last: Mutex<Option<FileState>>,
}

impl PushStatusFile {
    /// `None`：没有配置状态文件，每个通道都不可投递。
    pub fn new(path: Option<PathBuf>) -> Self {
        Self {
            path,
            last: Mutex::new(None),
        }
    }

    fn note(&self, path: &Path, state: FileState) {
        let mut last = self
            .last
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if *last == Some(state) {
            return;
        }
        *last = Some(state);
        if state == FileState::Current {
            tracing::info!(path = %path.display(), "push channel status file is current");
        } else {
            tracing::warn!(
                path = %path.display(),
                state = ?state,
                "push channel status file not usable; every channel reports deliverable=false"
            );
        }
    }
}

fn parse(bytes: &[u8], now_ms: i64) -> Result<Document, FileState> {
    if bytes.len() > MAX_BYTES {
        return Err(FileState::Unreadable);
    }
    let document: Document = serde_json::from_slice(bytes).map_err(|_| FileState::WrongSchema)?;
    if document.schema != SCHEMA {
        return Err(FileState::WrongSchema);
    }
    if document.valid_until_ms <= now_ms {
        return Err(FileState::Expired);
    }
    Ok(document)
}

fn lists(document: &Document, app_id: &str, provider: &str) -> bool {
    document
        .applications
        .iter()
        .any(|app| app.app_id == app_id && app.providers.iter().any(|name| name == provider))
}

#[async_trait::async_trait]
impl PushChannelStatusPort for PushStatusFile {
    async fn deliverable(&self, app_id: &str, provider: &str) -> bool {
        let Some(path) = &self.path else {
            return false;
        };
        let now_ms = chrono::Utc::now().timestamp_millis();
        let parsed = match tokio::fs::read(path).await {
            Ok(bytes) => parse(&bytes, now_ms),
            Err(_) => Err(FileState::Unreadable),
        };
        match parsed {
            Ok(document) => {
                self.note(path, FileState::Current);
                lists(&document, app_id, provider)
            }
            Err(state) => {
                self.note(path, state);
                false
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const NOW: i64 = 1_800_000_000_000;

    fn file(content: &[u8]) -> (PushStatusFile, PathBuf) {
        let path = std::env::temp_dir().join(format!("flare-push-status-{}", uuid::Uuid::new_v4()));
        std::fs::write(&path, content).unwrap();
        (PushStatusFile::new(Some(path.clone())), path)
    }

    fn document(valid_until_ms: i64) -> Vec<u8> {
        serde_json::to_vec(&json!({
            "schema": SCHEMA,
            "valid_until_ms": valid_until_ms,
            "applications": [
                {"app_id": "app-a", "providers": ["apns", "fcm"]},
                {"app_id": "app-b", "providers": ["getui"]}
            ]
        }))
        .unwrap()
    }

    #[tokio::test]
    async fn without_a_configured_file_nothing_is_deliverable() {
        assert!(!PushStatusFile::new(None).deliverable("app-a", "fcm").await);
    }

    #[tokio::test]
    async fn a_listed_channel_is_deliverable_and_others_are_not() {
        let (status, path) = file(&document(i64::MAX));
        assert!(status.deliverable("app-a", "fcm").await);
        assert!(status.deliverable("app-b", "getui").await);
        assert!(!status.deliverable("app-a", "getui").await);
        assert!(!status.deliverable("app-c", "fcm").await);
        std::fs::remove_file(path).unwrap();
        // 文件没了就读不出，当场按不可投递算，不沿用上一次读到的。
        assert!(!status.deliverable("app-a", "fcm").await);
    }

    #[test]
    fn expired_wrong_schema_and_damaged_files_are_not_usable() {
        assert!(parse(&document(NOW + 1), NOW).is_ok());
        assert_eq!(parse(&document(NOW), NOW).err(), Some(FileState::Expired));
        let other = serde_json::to_vec(&json!({
            "schema": "flare.mobile-push-applications/v2",
            "valid_until_ms": NOW + 1,
            "applications": []
        }))
        .unwrap();
        assert_eq!(parse(&other, NOW).err(), Some(FileState::WrongSchema));
        assert_eq!(parse(b"{not json", NOW).err(), Some(FileState::WrongSchema));
        assert_eq!(
            parse(&vec![b' '; MAX_BYTES + 1], NOW).err(),
            Some(FileState::Unreadable)
        );
    }

    #[tokio::test]
    async fn an_expired_file_lists_nothing() {
        let (status, path) = file(&document(1));
        assert!(!status.deliverable("app-a", "fcm").await);
        std::fs::remove_file(path).unwrap();
    }
}
