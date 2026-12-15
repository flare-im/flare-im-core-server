//! [`RosterPolicy`] 的 gRPC 实现：经进程级通道解析器调部署配置的名册策略服务。

use std::collections::HashSet;
use std::sync::Arc;

use flare_im_core_service_kit::discovery::GrpcChannelResolver;
use flare_im_core_service_kit::roster_policy::check_channels;
use flare_im_server_runtime::context::Context;
use flare_im_server_runtime::error::{FlareError, Result};

use crate::domain::ports::{RosterDisclosure, RosterPolicy};

/// 名册策略服务客户端；没配地址时每次检查都失败（调用方 fail closed）。
pub struct GrpcRosterPolicy {
    channels: Arc<GrpcChannelResolver>,
    endpoint: Option<String>,
}

impl GrpcRosterPolicy {
    pub fn new(channels: Arc<GrpcChannelResolver>, endpoint: Option<String>) -> Self {
        Self { channels, endpoint }
    }
}

#[async_trait::async_trait]
impl RosterPolicy for GrpcRosterPolicy {
    fn configured(&self) -> bool {
        self.endpoint.is_some()
    }

    async fn allowed_channels(
        &self,
        ctx: &Context,
        channels: &[(String, bool)],
        disclosure: RosterDisclosure,
    ) -> Result<HashSet<String>> {
        let ids: Vec<String> = channels.iter().map(|(id, _)| id.clone()).collect();
        let visibility = check_channels(&self.channels, self.endpoint.as_deref(), ctx, &ids)
            .await
            .map_err(FlareError::from)?;
        Ok(channels
            .iter()
            .filter(|(id, external)| match disclosure {
                RosterDisclosure::Full => visibility.allows_full_roster(id, *external),
                RosterDisclosure::SenderReceipts => {
                    visibility.allows_sender_receipts(id, *external)
                }
                RosterDisclosure::OtherUnread => visibility.allows_unread_roster(id),
            })
            .map(|(id, _)| id.clone())
            .collect())
    }
}
