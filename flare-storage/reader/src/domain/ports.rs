//! 调外部的端口。

use std::collections::HashSet;

use flare_im_server_runtime::error::Result;

pub struct RetentionTarget<'a> {
    pub conversation_id: &'a str,
    pub server_id: &'a str,
    pub sender_id: &'a str,
}

/// One availability bit per target in request order. Never returns the retained payload.
#[async_trait::async_trait]
pub trait RetentionReadPort: Send + Sync {
    async fn available(
        &self,
        app_id: &str,
        viewer: &str,
        targets: &[RetentionTarget<'_>],
    ) -> Result<Vec<bool>>;
}

/// 名册策略：名单由业务系统管理的群，调用者能否看到群通知里的身份由策略服务实时回答。
#[async_trait::async_trait]
pub trait RosterPolicy: Send + Sync {
    /// 返回 `channels` 中允许调用者看完整名单的 channel（全部按外部管理的群判断）。查询失败返回
    /// 错误，调用方按 fail closed 处理（一个都不放）。
    async fn full_roster_channels(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        channels: &[String],
    ) -> Result<HashSet<String>>;
}
