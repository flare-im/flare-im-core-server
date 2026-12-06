//! 发布应用配置通知：校验发布者的命名空间 → 版本单调地发布一次。

use std::sync::Arc;

use flare_im_server_runtime::error::FlareError;

use crate::application::commands::app_notice::PublishAppNotice;
use crate::domain::aggregate::{NoticeDenied, NoticeOutcome, NoticePublishers};
use crate::domain::ports::app_notice::AppNotices;

#[derive(Debug)]
pub enum NoticeFailure {
    /// No notice channel is configured.
    ChannelMissing,
    /// Outside the publisher's namespace, or malformed.
    Denied(NoticeDenied),
    /// The channel failed.
    Unavailable(FlareError),
}

pub struct AppNoticeHandler {
    notices: Option<Arc<dyn AppNotices>>,
    publishers: NoticePublishers,
}

impl AppNoticeHandler {
    pub fn new(notices: Option<Arc<dyn AppNotices>>, publishers: NoticePublishers) -> Self {
        Self {
            notices,
            publishers,
        }
    }

    /// 已有不低于它的版本时不再发布，`accepted = false`。
    pub async fn publish(
        &self,
        command: &PublishAppNotice,
    ) -> Result<NoticeOutcome, NoticeFailure> {
        let notices = self
            .notices
            .as_deref()
            .ok_or(NoticeFailure::ChannelMissing)?;
        if command.version == 0 {
            return Err(NoticeFailure::Denied(NoticeDenied::InvalidVersion));
        }
        self.publishers
            .authorize(&command.service, &command.app_id, &command.topic)
            .map_err(NoticeFailure::Denied)?;
        let outcome = notices
            .publish(&command.app_id, &command.topic, command.version)
            .await
            .map_err(NoticeFailure::Unavailable)?;
        tracing::info!(
            service = %command.service,
            app_id = %command.app_id,
            topic = %command.topic,
            version = command.version,
            accepted = outcome.accepted,
            current_version = outcome.current_version,
            "app notice published"
        );
        Ok(outcome)
    }
}
