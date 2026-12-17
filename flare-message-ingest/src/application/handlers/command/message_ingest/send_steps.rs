//! 单条发送主链上从编排里拆出的步骤：幂等起始、限流、阅后即焚、PreSend、会话确保与发布。

use std::ops::ControlFlow;
use std::sync::Arc;
use std::time::Instant;

use flare_im_core_contracts::Ctx;
use flare_im_core_service_kit::app_runtime::AppLookup;
use flare_im_server_runtime::auth::SignedActorType;
use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, Result};
use flare_im_server_runtime::grpc::middleware::signed_context::VerifiedContext;

use super::{
    IdempotencyReservation, MessageIngestHandler, after_pre_send, apply_stage_timeout,
    ensure_app_attributes_match, recoverable_publish_failure_outcome,
};
use crate::application::commands::{CardPostPolicyContext, SendMessageCommand, SendMessageOutcome};
use crate::application::handlers::command::build_conversation_ensure_request_from_message;
use crate::domain::aggregate::PersistenceMode;
use crate::domain::aggregate::SendAckDurability;

impl MessageIngestHandler {
    /// 摄入边界幂等：Redis 命中回放首发结果（`Break`），否则返回本次发送的占位（`Continue`）。
    pub(super) async fn begin_idempotent_send(
        &self,
        app_id: &str,
        message: &flare_im_core_protocol::common::Message,
        idem_key: Option<&String>,
        fingerprint: String,
    ) -> Result<ControlFlow<SendMessageOutcome, Option<IdempotencyReservation>>> {
        let mut reservation = None;
        if let (Some(store), Some(key)) = (self.idempotency.as_ref(), idem_key) {
            let idempotency_start = Instant::now();
            match store.begin(key).await? {
                crate::domain::ports::IdempotencyBegin::Replay(record) => {
                    // 同一个 key 下的首发必须是同一种发送：代发卡只回放签名摘要相同的那张卡，
                    // 用户发送（摘要为空）不会回放成代发卡，反之亦然。
                    if record.fingerprint != fingerprint {
                        self.metrics.observe_send_stage(
                            "idempotency",
                            "conflict",
                            idempotency_start.elapsed(),
                        );
                        return Err(ErrorBuilder::new(
                            ErrorCode::PermissionDenied,
                            "client message id already used by another send",
                        )
                        .build_error());
                    }
                    // 真正的重试：返回首发的 (server_id, conversation_seq)，绝不再分配 seq / 再投递。
                    self.metrics.observe_send_stage(
                        "idempotency",
                        "replay",
                        idempotency_start.elapsed(),
                    );
                    return Ok(ControlFlow::Break(SendMessageOutcome {
                        message_id: record.server_id,
                        conversation_seq: record.conversation_seq,
                        durability: record.durability,
                    }));
                }
                crate::domain::ports::IdempotencyBegin::InFlight => {
                    self.metrics.observe_send_stage(
                        "idempotency",
                        "inflight",
                        idempotency_start.elapsed(),
                    );
                    return Err(ErrorBuilder::new(
                        ErrorCode::ServiceUnavailable,
                        "duplicate send in progress; retry shortly",
                    )
                    .build_error());
                }
                crate::domain::ports::IdempotencyBegin::Fresh => {
                    self.metrics.observe_send_stage(
                        "idempotency",
                        "fresh",
                        idempotency_start.elapsed(),
                    );
                    // 从这里起每条退出路径都要释放或提交占位，包括被取消（见守卫说明）。
                    let guard =
                        IdempotencyReservation::new(Arc::clone(store), key, fingerprint.clone());
                    // Redis 未命中不等于首发：首发结果可能已过 Redis 窗口。只有策略判定为过窗重发时才回查
                    // 持久账本，命中就与 Redis 命中一样回首发结果，并把它回填进 Redis。平台代发卡不回查：
                    // 账本不记签名摘要，没法保证"只回放签名的那张卡"；代发卡的重投本就落在 Redis 窗口内。
                    if fingerprint.is_empty() {
                        match self.replay_from_ledger(app_id, message).await {
                            Ok(None) => {}
                            Ok(Some(outcome)) => {
                                let result = Ok(outcome);
                                guard.settle(&result).await;
                                return result.map(ControlFlow::Break);
                            }
                            Err(error) => {
                                let result: Result<SendMessageOutcome> = Err(error);
                                guard.settle(&result).await;
                                return result.map(ControlFlow::Break);
                            }
                        }
                    }
                    reservation = Some(guard);
                }
            }
        }
        Ok(ControlFlow::Continue(reservation))
    }

    pub(super) fn check_send_rate_limit(
        &self,
        app_id: &str,
        app_lookup: &AppLookup,
        message: &flare_im_core_protocol::common::Message,
    ) -> Result<()> {
        if let Some(limiter) = self.send_rate_limiter.as_ref() {
            let rate_limit_start = Instant::now();
            let app_send_qps = app_lookup.core_quota().send_qps;
            if let Err(error) = limiter.check(app_id, app_send_qps, message) {
                self.metrics.observe_send_stage(
                    "rate_limit",
                    "rejected",
                    rate_limit_start.elapsed(),
                );
                return Err(error);
            }
            self.metrics
                .observe_send_stage("rate_limit", "accepted", rate_limit_start.elapsed());
        }
        Ok(())
    }

    pub(super) async fn run_pre_send_stage(
        &self,
        ctx: &Ctx,
        message: flare_im_core_protocol::common::Message,
        app_id: &str,
    ) -> Result<flare_im_core_protocol::common::Message> {
        // 2. 执行 PreSend Hook（经统一扩展编排器）
        // System/notification messages of a trusted business integration service have a
        // verified Service provenance. They do not represent a user pre-send action; a business
        // PreSend hook only accepts signed User callers. Never infer this
        // bypass from message.source or attributes supplied by the client.
        let execute_user_pre_send = !ctx
            .get_data::<VerifiedContext>()
            .and_then(|verified| verified.claims())
            .is_some_and(|claims| {
                claims.actor_type == SignedActorType::Service
                    && (self.trusted_integrations.contains(&claims.actor_id)
                        || flare_im_core_service_kit::platform_send::is_platform_system_sender(
                            claims,
                        ))
            });
        // A platform card post was verified as exactly this message; keep it to restore after the
        // hook (see `after_pre_send`). Other sends only keep their conversation.
        let card_post = Self::card_post_fingerprint(ctx)
            .is_some()
            .then(|| message.clone());
        let conversation_id = message.conversation_id.clone();
        let policy_ctx = ctx
            .get_data::<CardPostPolicyContext>()
            .map_or(ctx, |policy| &policy.0);
        let hook_context = self
            .measure_stage(
                "pre_send_hook",
                self.extension_orchestrator.execute_pre_send(
                    policy_ctx,
                    message,
                    execute_user_pre_send,
                ),
            )
            .await?;
        let mut message = after_pre_send(hook_context.message, card_post, &conversation_id)?;
        validate_image_group_thumbnails(&message)?;

        // PreSend Hook 可以整体改写 attributes：改出别的应用声明即拒绝。落库应用只认消息头，
        // 但带着别的应用声明的消息不该再往下游走。
        ensure_app_attributes_match(&message, app_id)?;
        // The live delivery and the writer's stored envelope carry the same verified scope.
        message
            .attributes
            .insert("app_id".into(), app_id.to_string());
        Ok(message)
    }

    /// 4. 确保会话存在（用户收件箱 `inbox:<user_id>` 不是真实会话，仅在线推送，不落会话表）
    pub(super) async fn ensure_conversation_stage(
        &self,
        ctx: &Ctx,
        message: &flare_im_core_protocol::common::Message,
        app_id: &str,
    ) -> Result<()> {
        if !flare_im_core_contracts::constants::user_inbox::is_user_inbox_conversation_id(
            &message.conversation_id,
        ) {
            let ensure_request = build_conversation_ensure_request_from_message(message, app_id);
            if message.retention_policy.is_some()
                && message.conversation_type()
                    == flare_im_core_protocol::common::ConversationType::Single
            {
                // An asynchronous first send has no membership snapshot to bind yet.
                self.conversation_ensure_service
                    .ensure_conversation_sync(ctx, &ensure_request)
                    .await?;
                return Ok(());
            }
            self.measure_stage(
                "conversation_ensure",
                self.conversation_ensure_service
                    .ensure_conversation(ctx, &ensure_request),
            )
            .await?;
        } else {
            self.observe_skipped_stage("conversation_ensure");
        }
        Ok(())
    }

    /// 发布到主消息流。WAL 已写入的持久消息发布失败时回 `Some(WalAccepted)`，交给重放恢复。
    pub(super) async fn publish_after_wal(
        &self,
        ctx: &Ctx,
        submission: &crate::domain::aggregate::MessageSubmission,
        profile: &crate::domain::aggregate::MessageProfile,
        persistence_mode: PersistenceMode,
        durability: SendAckDurability,
    ) -> Result<Option<SendMessageOutcome>> {
        let publish_result = self
            .measure_stage(
                "mq_publish",
                apply_stage_timeout(
                    "mq_publish",
                    self.send_publish_timeout,
                    self.message_ingest_service.push_message(
                        ctx,
                        submission,
                        profile,
                        persistence_mode,
                    ),
                ),
            )
            .await;
        if let Err(error) = publish_result {
            if let Some(outcome) = recoverable_publish_failure_outcome(submission, durability) {
                tracing::warn!(
                    message_id = %submission.message_id,
                    conversation_id = %submission.message.conversation_id,
                    error = %error,
                    "MQ publish failed after WAL append; returning WAL accepted and relying on replay"
                );
                return Ok(Some(outcome));
            }
            return Err(error);
        }
        Ok(None)
    }
}

/// Validate before hooks. The final decorated message is checked again at separation.
pub(super) fn message_with_burn_policy(
    cmd: SendMessageCommand,
) -> Result<flare_im_core_protocol::common::Message> {
    let mut message = cmd.message;
    validate_image_group_thumbnails(&message)?;
    crate::domain::aggregate::RetainedPayload::validate(&message)?;
    if message.retention_policy.is_some() {
        message.attributes.remove("group_member_ids");
        message.attributes.remove("transient_content");
        message.reaction_states.clear();
        message.status = flare_im_core_protocol::common::MessageStatus::Created.into();
        message.offline_push_info = None;
        message.extensions.clear();
    }
    Ok(message)
}

fn validate_image_group_thumbnails(
    message: &flare_im_core_protocol::common::Message,
) -> Result<()> {
    if message
        .content
        .as_ref()
        .is_some_and(|content| !content.has_valid_image_group_thumbnails())
    {
        return Err(flare_im_server_runtime::flare_err!(
            ErrorCode::InvalidParameter,
            "invalid image group thumbnails"
        ));
    }
    Ok(())
}

pub(super) fn persistence_mode_for(
    profile: &crate::domain::aggregate::MessageProfile,
    message: &flare_im_core_protocol::common::Message,
) -> PersistenceMode {
    if profile.is_temporary() {
        PersistenceMode::ForcePushOnly
    } else if profile.is_notification() {
        // NotificationContent.persistent=false → 仅在线推送，不走 storage 队列（BusinessEphemeral）
        match crate::domain::aggregate::notification_persistent(message) {
            Some(false) => PersistenceMode::ForcePushOnly,
            _ => PersistenceMode::Auto,
        }
    } else {
        PersistenceMode::Auto
    }
}

#[cfg(test)]
mod retention_tests {
    use super::*;
    use flare_im_core_contracts::message::burn_after_read_policy;
    use flare_im_core_protocol::common::{
        ContentVisibility, ConversationType, ImageContent, ImageInfo, Message, MessageContent,
        MessageSource, MessageType, TextContent, message_content::Content,
    };

    fn send(kind: MessageType, content: Content, seconds: i64) -> SendMessageCommand {
        let mut policy = burn_after_read_policy(Some(seconds), None);
        policy.visibility_after_expiration = ContentVisibility::Purged.into();
        SendMessageCommand {
            message: Message {
                client_msg_id: "client".into(),
                source: MessageSource::User.into(),
                conversation_type: ConversationType::Single.into(),
                message_type: kind.into(),
                content: Some(MessageContent {
                    content: Some(content),
                }),
                retention_policy: Some(policy),
                ..Default::default()
            },
            conversation_id: "single:a:b".into(),
        }
    }

    #[test]
    fn retention_rejects_reusable_image_urls() {
        let content = Content::Image(ImageContent {
            source: Some(ImageInfo {
                url: "https://example.invalid/file".into(),
                ..Default::default()
            }),
            ..Default::default()
        });
        assert!(message_with_burn_policy(send(MessageType::Image, content, 10)).is_err());
    }

    #[test]
    fn retention_refuses_a_client_chosen_text_duration() {
        let content = Content::Text(TextContent {
            text: "x".into(),
            ..Default::default()
        });
        assert!(message_with_burn_policy(send(MessageType::Text, content, 11)).is_err());
    }
}
