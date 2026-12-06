//! [`RosterPolicy`] 的 gRPC 实现：经进程级通道解析器调部署配置的名册策略服务。

use std::collections::HashSet;
use std::sync::Arc;

use flare_im_core_service_kit::discovery::GrpcChannelResolver;
use flare_im_core_service_kit::roster_policy::check_channels;
use flare_im_server_runtime::context::Context;
use flare_im_server_runtime::error::{FlareError, Result};

use crate::domain::ports::RosterPolicy;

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
    async fn full_roster_channels(
        &self,
        ctx: &Context,
        channels: &[String],
    ) -> Result<HashSet<String>> {
        let visibility = check_channels(&self.channels, self.endpoint.as_deref(), ctx, channels)
            .await
            .map_err(FlareError::from)?;
        Ok(channels
            .iter()
            .filter(|id| visibility.allows_full_roster(id, true))
            .cloned()
            .collect())
    }
}
