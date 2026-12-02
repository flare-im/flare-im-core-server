//! 应用投影对账：控制面 `GetVersions` 用来发现落后的应用并重推。

use std::collections::HashMap;

use flare_im_server_runtime::error::Result;

use crate::domain::write_repo::AppProjectionRepository;

/// 本地持有的 `app_version`（核不消费功能开关投影，`features_version` 恒为 0，由接口层填）。
pub async fn app_projection_versions<R: AppProjectionRepository>(
    repository: &R,
    app_ids: &[String],
) -> Result<HashMap<String, u64>> {
    Ok(repository.versions(app_ids).await?.into_iter().collect())
}
