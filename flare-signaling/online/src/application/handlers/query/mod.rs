//! 查询处理器（查询侧）- 直接调用基础设施层，不经过领域服务
//!
//! 在 CQRS 架构中，查询侧通常直接调用基础设施层（仓储实现），
//! 因为查询是只读操作，不涉及业务逻辑，不需要经过领域层。

use std::collections::HashMap;
use std::sync::Arc;

use tracing::instrument;

use crate::application::queries::GetOnlineStatusQuery;
use crate::domain::aggregate::OnlineStatusRecord;
use flare_im_server_runtime::error::Result;
/// 在线状态查询处理器（查询侧）
///
/// 直接调用基础设施层的仓储实现，不经过领域服务
pub struct OnlineQueryHandler<R: crate::domain::write_repo::ConversationRepository + Send + Sync> {
    repository: Arc<R>,
}

impl<R: crate::domain::write_repo::ConversationRepository + Send + Sync> OnlineQueryHandler<R> {
    pub fn new(repository: Arc<R>) -> Self {
        Self { repository }
    }

    /// 查询在线状态（直接调用基础设施层）：每个请求的用户都有一条，查不到会话的是离线。
    #[instrument(skip(self), fields(user_count = query.user_ids.len()))]
    pub async fn get_online_status(
        &self,
        app_id: &str,
        query: GetOnlineStatusQuery,
    ) -> Result<HashMap<String, OnlineStatusRecord>> {
        let statuses = self
            .repository
            .fetch_statuses(app_id, &query.user_ids)
            .await?;

        Ok(query
            .user_ids
            .into_iter()
            .map(|user_id| {
                let status = statuses
                    .get(&user_id)
                    .cloned()
                    .unwrap_or_else(OnlineStatusRecord::offline);
                (user_id, status)
            })
            .collect())
    }
}
pub mod presence_watch;
