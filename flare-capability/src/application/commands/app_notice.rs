//! 发布应用配置通知：校验发布者的命名空间 → 版本单调地发布一次。

use flare_im_server_runtime::error::Result;

use crate::domain::aggregate::{NoticeDenied, NoticeOutcome, NoticePublishers};
use crate::domain::ports::app_notice::AppNotices;

/// 服务 `service` 为 `app_id`（`*` 为全部应用）发布 `topic` 的 `version`。不在命名空间内、
/// 格式不对的返回 [`NoticeDenied`]；已有不低于它的版本时不再发布，`accepted = false`。
pub async fn publish_app_notice(
    notices: &dyn AppNotices,
    publishers: &NoticePublishers,
    service: &str,
    app_id: &str,
    topic: &str,
    version: u64,
) -> std::result::Result<Result<NoticeOutcome>, NoticeDenied> {
    if version == 0 {
        return Err(NoticeDenied::InvalidVersion);
    }
    publishers.authorize(service, app_id, topic)?;
    let outcome = notices.publish(app_id, topic, version).await;
    if let Ok(outcome) = &outcome {
        tracing::info!(
            %service,
            %app_id,
            %topic,
            version,
            accepted = outcome.accepted,
            current_version = outcome.current_version,
            "app notice published"
        );
    }
    Ok(outcome)
}
