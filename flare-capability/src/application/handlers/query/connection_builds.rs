//! Reads an app's online build distribution and stamps when it was collected.

use std::sync::Arc;

use flare_im_server_runtime::error::Result;

use crate::application::queries::connection_builds::AppConnectionBuilds;
use crate::domain::ports::connection_builds::{ConnectionBuildStats, ConnectionBuildSummary};

/// The distribution plus the collection time (Unix ms).
pub struct CollectedConnectionBuilds {
    pub summary: ConnectionBuildSummary,
    pub collected_at_ms: i64,
}

pub struct ConnectionBuildsQueryHandler {
    source: Arc<dyn ConnectionBuildStats>,
}

impl ConnectionBuildsQueryHandler {
    pub fn new(source: Arc<dyn ConnectionBuildStats>) -> Self {
        Self { source }
    }

    pub async fn app_builds(
        &self,
        query: &AppConnectionBuilds,
    ) -> Result<CollectedConnectionBuilds> {
        let collected_at_ms = now_ms();
        let summary = self
            .source
            .app_builds(&query.app_id, collected_at_ms)
            .await?;
        Ok(CollectedConnectionBuilds {
            summary,
            collected_at_ms,
        })
    }
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}
