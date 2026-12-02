//! 存储处理器（编排层）- 处理主消息流上的持久消息与事件
//!
//! ## 核心职责
//! 1. 处理入口层从主流信封解出的 [`MainStreamEntry`]
//! 2. 根据消息类型路由到消息 fanout 服务或事件领域服务
//! 3. 将持久消息/事件 fanout 到存储流与推送流
//!
//! ## 设计原则
//! - 编排层：不包含业务逻辑，只负责流程编排
//! - 依赖注入：通过构造函数注入所有依赖
//! - 简化处理：主消息流只做 fanout，不再承担消息摄入职责

use std::sync::Arc;

use flare_im_core_contracts::Ctx;
use tracing::instrument;

use crate::application::commands::MainStreamEntry;
use crate::application::handlers::command::{EventDomainService, MessageFanoutService};
use flare_im_server_runtime::error::Result;

/// 存储处理器（编排层）
pub struct StorageHandler {
    /// 消息 fanout 服务
    message_fanout_service: Arc<MessageFanoutService>,
    /// 事件领域服务
    event_domain_service: Arc<EventDomainService>,
}

impl StorageHandler {
    pub fn new(
        message_fanout_service: Arc<MessageFanoutService>,
        event_domain_service: Arc<EventDomainService>,
    ) -> Self {
        Self {
            message_fanout_service,
            event_domain_service,
        }
    }

    /// 把主流上的一条持久消息或事件拆分到存储流与推送流。
    #[instrument(skip(self, ctx, entry), fields(
        request_id = %ctx.request_id(),
        trace_id = %ctx.trace_id(),
    ))]
    pub async fn handle_entry(&self, ctx: &Ctx, entry: MainStreamEntry) -> Result<()> {
        match entry {
            MainStreamEntry::Message {
                message,
                recipient_user_ids,
                large_conversation,
                ingestion_ts_ms,
            } => {
                self.message_fanout_service
                    .persist_and_push_with_recipients(
                        ctx,
                        message,
                        recipient_user_ids,
                        large_conversation,
                        ingestion_ts_ms,
                    )
                    .await?;
            }
            MainStreamEntry::Event {
                event,
                recipient_user_ids,
            } => {
                self.event_domain_service
                    .persist_and_push_with_recipients(ctx, event, recipient_user_ids)
                    .await?;
            }
        }
        Ok(())
    }
}
