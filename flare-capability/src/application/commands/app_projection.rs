//! 应用投影写路径：校验来件 → 按 version 幂等落表。

use flare_im_server_runtime::error::Result;

use crate::domain::aggregate::{AppProjectionOutcome, AppProjectionRecord};
use crate::domain::write_repo::AppProjectionRepository;

/// 应用一条已校验的应用投影。旧版本来件不报错，只返回 `accepted = false` 与本地版本，
/// 控制面据此判断是否需要重推。
pub async fn apply_app_projection<R: AppProjectionRepository>(
    repository: &R,
    record: &AppProjectionRecord,
) -> Result<AppProjectionOutcome> {
    let outcome = repository.upsert_if_newer(record).await?;
    if outcome.accepted {
        tracing::info!(
            app_id = %record.app_id,
            status = record.status.as_str(),
            version = record.version,
            "app projection applied"
        );
    } else {
        tracing::debug!(
            app_id = %record.app_id,
            incoming_version = record.version,
            current_version = outcome.current_version,
            "app projection ignored: not newer than local"
        );
    }
    Ok(outcome)
}
