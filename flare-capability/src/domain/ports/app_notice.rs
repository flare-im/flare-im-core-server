//! Port of app config notices: "topic `T` of app `X` moved to version `V`", announced to
//! that app's online clients (every app for `*`) at most once per version.

use flare_im_server_runtime::error::Result;

use crate::domain::aggregate::NoticeOutcome;

#[async_trait::async_trait]
pub trait AppNotices: Send + Sync {
    /// Publishes `version` of `topic` for `app_id` when it is above the last published one;
    /// an equal or older version is not published again and reports the current one.
    async fn publish(&self, app_id: &str, topic: &str, version: u64) -> Result<NoticeOutcome>;
}
