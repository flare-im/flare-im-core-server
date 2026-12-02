//! 推送应用层处理器
//!
//! 职责：接收命令 → 调用 PushDomainService（业务下沉领域层）→ 汇总成 [`PushReport`]；
//! 入口层把它转成 proto 响应。

use std::sync::Arc;

use chrono::Utc;
use flare_im_core_contracts::Ctx;
use tracing::instrument;

use crate::application::commands::{
    ConversationPayload, DeliverToConversationCommand, PushAckCommand, PushCapabilityCommand,
    PushCustomDataCommand, PushEventCommand, PushMessageCommand, PushNotificationCommand,
};
use crate::application::handlers::{EventEnvelopePushRequest, PushDomainService};
use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, Result};

/// 一次推送的结果：总数与按用户的明细，共用同一个窗口 ID 与时间。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PushReport {
    pub window_id: String,
    /// 推送时刻，Unix epoch millis
    pub at_ms: i64,
    pub pushed_device_count: i32,
    pub offline_pending_count: i32,
    pub user_results: Vec<UserPushReport>,
}

/// 一个用户的推送结果。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct UserPushReport {
    pub user_id: String,
    pub pushed_device_count: i32,
    pub offline_pending_count: i32,
}

impl PushReport {
    fn now(window_id: String) -> Self {
        Self {
            window_id,
            at_ms: Utc::now().timestamp_millis(),
            ..Default::default()
        }
    }

    /// 按用户的 `(user_id, pushed, failed, offline)` 汇总；返回报告与失败的连接总数。
    fn from_rows(window_id: String, rows: Vec<(String, i32, i32, i32)>) -> (Self, i32) {
        let mut report = Self::now(window_id);
        let mut total_failed: i32 = 0;
        for (user_id, pushed, fail, offline) in rows {
            report.pushed_device_count = report.pushed_device_count.saturating_add(pushed);
            report.offline_pending_count = report.offline_pending_count.saturating_add(offline);
            total_failed = total_failed.saturating_add(fail);
            report.user_results.push(UserPushReport {
                user_id,
                pushed_device_count: pushed,
                offline_pending_count: offline,
            });
        }
        (report, total_failed)
    }
}

/// 推送处理器：门面，委托领域服务完成推送业务
pub struct PushHandler {
    push_domain_service: Arc<PushDomainService>,
}

impl PushHandler {
    pub fn new(push_domain_service: Arc<PushDomainService>) -> Self {
        Self {
            push_domain_service,
        }
    }

    /// PushMessage：将 `Message` 列表封装为 `MessagePush` 并下行至各用户在线连接。
    #[instrument(skip(self, req), fields(user_count = req.user_ids.len(), message_count = req.messages.len()))]
    pub async fn handle_push_message(
        &self,
        ctx: &Ctx,
        req: PushMessageCommand,
    ) -> Result<PushReport> {
        if req.user_ids.is_empty() {
            return Err(ErrorBuilder::new(
                flare_im_server_runtime::error::ErrorCode::InvalidParameter,
                "PushMessage: user_ids is empty",
            )
            .build_error());
        }
        if req.messages.is_empty() {
            return Err(ErrorBuilder::new(
                flare_im_server_runtime::error::ErrorCode::InvalidParameter,
                "PushMessage: messages is empty",
            )
            .build_error());
        }

        let options = req.options.unwrap_or_default();
        let per_user = self
            .push_domain_service
            .push_message_push_to_users(ctx, &req.user_ids, req.messages, &options)
            .await?;

        let (report, total_failed) =
            PushReport::from_rows(uuid::Uuid::new_v4().to_string(), per_user);
        if total_failed > 0 {
            return Err(ErrorBuilder::new(
                ErrorCode::ServiceUnavailable,
                "PushMessage: failed to write to one or more online connections",
            )
            .details(format!(
                "pushed_device_count={}, failed_connection_count={total_failed}, offline_pending_count={}",
                report.pushed_device_count, report.offline_pending_count
            ))
            .build_error());
        }
        Ok(report)
    }

    /// DeliverToConversation（统一读扩散）：把会话载荷扇给"本网关节点订阅该会话的在线连接"。
    /// 上游无需解析收件人；无本地订阅者时为空操作（成功 0）。
    /// 载荷由 oneof 显式判别：messages（MessagePush）/ events（EventEnvelope）/ ping（纯水位）。
    #[instrument(skip(self, req), fields(conversation_id = %req.conversation_id))]
    pub async fn handle_deliver_to_conversation(
        &self,
        ctx: &Ctx,
        req: DeliverToConversationCommand,
    ) -> Result<PushReport> {
        let conversation_id = req.conversation_id;
        if conversation_id.trim().is_empty() {
            return Err(ErrorBuilder::new(
                ErrorCode::InvalidParameter,
                "DeliverToConversation: conversation_id is empty",
            )
            .build_error());
        }

        let invalid = |detail: &str| {
            Err(ErrorBuilder::new(
                ErrorCode::InvalidParameter,
                format!("DeliverToConversation: {detail}"),
            )
            .build_error())
        };
        let (pushed, failed) = match req.payload {
            Some(ConversationPayload::Messages(messages)) if !messages.is_empty() => {
                self.push_domain_service
                    .push_message_to_conversation(ctx, &conversation_id, messages)
                    .await?
            }
            Some(ConversationPayload::Messages(_)) => return invalid("messages payload is empty"),
            Some(ConversationPayload::Events {
                events,
                delivery_mode,
                inline_events_truncated,
            }) if !events.is_empty() => {
                let window_id = uuid::Uuid::new_v4().to_string();
                self.push_domain_service
                    .deliver_event_envelope_to_conversation(
                        ctx,
                        &conversation_id,
                        events,
                        &window_id,
                        0, // 水位由网关从 events 推断
                        delivery_mode,
                        inline_events_truncated,
                    )
                    .await?
            }
            Some(ConversationPayload::Events { .. }) => return invalid("events payload is empty"),
            Some(ConversationPayload::Ping {
                max_conversation_seq,
                delivery_mode,
                inline_events_truncated,
            }) if max_conversation_seq > 0 => {
                let window_id = uuid::Uuid::new_v4().to_string();
                self.push_domain_service
                    .deliver_event_envelope_to_conversation(
                        ctx,
                        &conversation_id,
                        Vec::new(),
                        &window_id,
                        max_conversation_seq,
                        delivery_mode,
                        inline_events_truncated,
                    )
                    .await?
            }
            Some(ConversationPayload::Ping { .. }) => {
                return invalid("ping requires max_conversation_seq > 0");
            }
            None => return invalid("missing payload"),
        };

        if failed > 0 {
            return Err(ErrorBuilder::new(
                ErrorCode::ServiceUnavailable,
                "DeliverToConversation: failed to write to one or more connections",
            )
            .details(format!("pushed={pushed}, failed={failed}"))
            .build_error());
        }
        Ok(PushReport {
            pushed_device_count: pushed,
            ..PushReport::now(uuid::Uuid::new_v4().to_string())
        })
    }

    /// PushEvent：将 `Event` 列表封装为 `EventEnvelope` 下行（与 PushMessage 对称，客户端走同一 `PayloadCommand::Message` + 内层 proto 解码）。
    #[instrument(skip(self, req), fields(user_count = req.user_ids.len(), event_count = req.events.len()))]
    pub async fn handle_push_event(&self, ctx: &Ctx, req: PushEventCommand) -> Result<PushReport> {
        if req.user_ids.is_empty() {
            return Err(ErrorBuilder::new(
                flare_im_server_runtime::error::ErrorCode::InvalidParameter,
                "PushEvent: user_ids is empty",
            )
            .build_error());
        }
        if req.events.is_empty()
            && (req.conversation_id.trim().is_empty() || req.max_conversation_seq == 0)
        {
            return Err(ErrorBuilder::new(
                flare_im_server_runtime::error::ErrorCode::InvalidParameter,
                "PushEvent: events is empty and ping fields are incomplete",
            )
            .build_error());
        }

        let options = req.options.unwrap_or_default();
        let window_id = uuid::Uuid::new_v4().to_string();
        let per_user = self
            .push_domain_service
            .push_event_envelope_to_users(
                ctx,
                EventEnvelopePushRequest {
                    user_ids: &req.user_ids,
                    events: req.events,
                    options: &options,
                    window_id: &window_id,
                    conversation_id: &req.conversation_id,
                    max_conversation_seq: req.max_conversation_seq,
                    delivery_mode: req.delivery_mode,
                    inline_events_truncated: req.inline_events_truncated,
                },
            )
            .await?;

        let (report, total_failed) = PushReport::from_rows(window_id, per_user);
        if total_failed > 0 {
            return Err(ErrorBuilder::new(
                ErrorCode::ServiceUnavailable,
                "PushEvent: failed to write to one or more online connections",
            )
            .details(format!(
                "pushed_device_count={}, failed_connection_count={total_failed}, offline_pending_count={}",
                report.pushed_device_count, report.offline_pending_count
            ))
            .build_error());
        }
        Ok(report)
    }

    /// PushNotification：编排领域层
    #[instrument(skip(self))]
    pub async fn handle_push_notification(
        &self,
        ctx: &Ctx,
        req: PushNotificationCommand,
    ) -> Result<PushReport> {
        let _ = (ctx, req);
        Ok(PushReport::now(uuid::Uuid::new_v4().to_string()))
    }

    /// PushAck：编排领域层（可委托 push_domain_service.push_ack_to_user）
    #[instrument(skip(self))]
    pub async fn handle_push_ack(&self, ctx: &Ctx, req: PushAckCommand) -> Result<PushReport> {
        if req.user_ids.is_empty() {
            return Err(ErrorBuilder::new(
                ErrorCode::InvalidParameter,
                "PushAck: user_ids is empty",
            )
            .build_error());
        }

        let options = req.options.unwrap_or_default();
        let per_user = self
            .push_domain_service
            .push_ack_to_users(ctx, &req.user_ids, req.ack, &options)
            .await?;
        // ACK 是尽力下发：写失败的连接不让整次推送失败。
        let (report, _failed) = PushReport::from_rows(uuid::Uuid::new_v4().to_string(), per_user);
        Ok(report)
    }

    /// PushCustom：编排领域层
    #[instrument(skip(self))]
    pub async fn handle_push_custom(
        &self,
        ctx: &Ctx,
        req: PushCustomDataCommand,
    ) -> Result<PushReport> {
        let _ = (ctx, req);
        Ok(PushReport::now(uuid::Uuid::new_v4().to_string()))
    }

    /// PushCapability: the plugin realtime packet to the users' connections on this node.
    #[instrument(skip(self, ctx, req), fields(user_count = req.user_ids.len()))]
    pub async fn handle_push_capability(
        &self,
        ctx: &Ctx,
        req: PushCapabilityCommand,
    ) -> Result<PushReport> {
        let options = req.options.unwrap_or_default();
        let per_user = self
            .push_domain_service
            .push_capability_to_users(ctx, &req.user_ids, &req.capability_id, req.packet, &options)
            .await?;
        // 插件实时包是尽力下发：失败数不进应答。
        let rows = per_user
            .into_iter()
            .map(|(user_id, pushed, _failed)| (user_id, pushed, 0, 0))
            .collect();
        let (report, _) = PushReport::from_rows(uuid::Uuid::new_v4().to_string(), rows);
        Ok(report)
    }

    /// 供 gRPC 层将 proto 请求转为 Command 时使用（可选）
    pub fn push_domain_service(&self) -> &Arc<PushDomainService> {
        &self.push_domain_service
    }
}
