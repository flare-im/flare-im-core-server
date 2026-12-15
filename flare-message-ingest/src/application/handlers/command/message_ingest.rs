//! 消息处理器（编排层）- 负责编排消息摄入主链
//!
//! ## 核心职责
//! 1. 消息校验（调用 MessageIngestService）
//! 2. Hook 执行（调用 ExtensionOrchestrator）
//! 3. 摄入主链编排（调用 MessageIngestService）
//! 4. 会话确保（调用 ConversationEnsureService）
//!
//! ## 设计原则
//! - 编排层：不包含业务逻辑，只负责流程编排
//! - 依赖注入：通过构造函数注入所有依赖
//! - CQRS：Command Handler 负责写操作

use std::future::Future;
use std::ops::ControlFlow;
use std::sync::Arc;
use std::time::{Duration, Instant};

use flare_im_core_contracts::Ctx;
use flare_im_core_service_kit::app_runtime::{AppAccessPolicy, AppLookup, AppRuntimeCache};
use flare_im_core_service_kit::metrics::MessageOrchestratorMetrics;
use flare_im_core_service_kit::trusted_integration::TrustedIntegrationPrincipals;
use flare_im_core_usage::UsageRecorder;
use futures::{StreamExt, stream};
use tokio::sync::Semaphore;
use tracing::instrument;

use crate::application::commands::{
    SendMessageCommand, SendMessageOutcome, SendSystemMessageCommand,
};
use crate::application::handlers::command::{ConversationEnsureService, MessageIngestService};
use crate::application::policy::SendRateLimiter;
use crate::domain::aggregate::PersistenceMode;
use crate::domain::aggregate::SendAckDurability;
use flare_im_core_message_pipeline::ExtensionOrchestrator;
use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, FlareError, Result};
use flare_im_server_runtime::grpc::middleware::signed_context::VerifiedContext;

mod send_steps;

use send_steps::{message_with_burn_policy, persistence_mode_for};

const MAX_BATCH_SEND_CONCURRENCY: usize = 32;
const MAX_BATCH_SEND_SIZE: usize = 1024;
const MAX_BACKGROUND_WAL_CLEANUP_CONCURRENCY: usize = 128;
/// 一次账本回查（含取连接）的上限：超时按读不了账本处理，回可重试错误。
const LEDGER_LOOKUP_TIMEOUT: Duration = Duration::from_secs(3);

/// 消息处理器（编排层）
pub struct MessageIngestHandler {
    /// 消息摄入服务
    message_ingest_service: Arc<MessageIngestService>,
    /// 扩展编排器（统一 Hook / Plugin 执行策略）
    extension_orchestrator: Arc<ExtensionOrchestrator>,
    /// 会话确保服务
    conversation_ensure_service: Arc<ConversationEnsureService>,
    /// 发送链路指标
    metrics: Arc<MessageOrchestratorMetrics>,
    /// broker 接受后的 WAL 清理可以后台执行；限制并发避免高峰期无界堆积。
    wal_cleanup_permits: Arc<Semaphore>,
    /// 摄入边界幂等存储（可选）：按 client_msg_id 去重重发，闭合丢-ACK 重试导致的重复 echo + seq 空洞。
    idempotency: Option<Arc<dyn crate::domain::ports::IngestIdempotencyStore>>,
    /// 发送幂等账本回查（可选）：Redis 未命中、且策略判定这是一次过窗重发时，读 Writer 落库时写下的结果。
    idempotency_ledger: Option<(
        Arc<dyn crate::domain::read_repo::IdempotencyLedger>,
        crate::domain::aggregate::LedgerLookbackPolicy,
    )>,
    /// 发送入口限流（可选）：按 app / app+sender / app+conversation 保护摄入边界。
    send_rate_limiter: Option<Arc<SendRateLimiter>>,
    /// 应用投影：`quota.core.send_qps` 优先于全局 app 阈值（0 = 回落）。
    app_runtime: AppRuntimeCache,
    app_policy: AppAccessPolicy,
    /// WAL 后 MQ publish 阶段超时。持久消息超时后返回 WalAccepted，交给 WAL replay 恢复。
    send_publish_timeout: Option<Duration>,
    /// 用量计数点（`messages.accepted`）：broker 确认接受后按应用与消息类别计一次。
    usage: UsageRecorder,
    /// 部署信任的业务集成服务身份：它们发的系统消息与通知不走用户 PreSend。
    trusted_integrations: TrustedIntegrationPrincipals,
}

impl MessageIngestHandler {
    pub fn new(
        message_ingest_service: Arc<MessageIngestService>,
        extension_orchestrator: Arc<ExtensionOrchestrator>,
        conversation_ensure_service: Arc<ConversationEnsureService>,
        metrics: Arc<MessageOrchestratorMetrics>,
    ) -> Self {
        Self {
            message_ingest_service,
            extension_orchestrator,
            conversation_ensure_service,
            metrics,
            wal_cleanup_permits: Arc::new(Semaphore::new(MAX_BACKGROUND_WAL_CLEANUP_CONCURRENCY)),
            idempotency: None,
            idempotency_ledger: None,
            send_rate_limiter: None,
            app_runtime: AppRuntimeCache::disabled(),
            app_policy: AppAccessPolicy::Lenient,
            send_publish_timeout: None,
            usage: UsageRecorder::disabled(),
            trusted_integrations: TrustedIntegrationPrincipals::default(),
        }
    }

    /// 接通摄入幂等存储（按 client_msg_id 去重重发）。未设置则退化为原行为（不去重）。
    pub fn with_idempotency(
        mut self,
        store: Arc<dyn crate::domain::ports::IngestIdempotencyStore>,
    ) -> Self {
        self.idempotency = Some(store);
        self
    }

    /// 接通发送幂等账本回查。只在 Redis 幂等存储也接通时生效：回查发生在 Redis 未命中之后。
    pub fn with_idempotency_ledger(
        mut self,
        ledger: Arc<dyn crate::domain::read_repo::IdempotencyLedger>,
        policy: crate::domain::aggregate::LedgerLookbackPolicy,
    ) -> Self {
        self.idempotency_ledger = Some((ledger, policy));
        self
    }

    pub fn with_app_runtime(mut self, app_runtime: AppRuntimeCache) -> Self {
        self.app_runtime = app_runtime;
        self
    }

    pub fn with_app_policy(mut self, app_policy: AppAccessPolicy) -> Self {
        self.app_policy = app_policy;
        self
    }

    pub fn with_send_rate_limiter(mut self, limiter: Arc<SendRateLimiter>) -> Self {
        self.send_rate_limiter = Some(limiter);
        self
    }

    pub fn with_trusted_integrations(mut self, trusted: TrustedIntegrationPrincipals) -> Self {
        self.trusted_integrations = trusted;
        self
    }

    pub fn with_usage(mut self, usage: UsageRecorder) -> Self {
        self.usage = usage;
        self
    }

    pub fn with_send_publish_timeout(mut self, timeout: Duration) -> Self {
        if timeout > Duration::ZERO {
            self.send_publish_timeout = Some(timeout);
        }
        self
    }

    /// 应用闸门。停用 / 删除中，或严格策略下没有投影：`PERMISSION_DENIED APP_UNAVAILABLE`，
    /// 是确定的应用结论。严格策略下投影读不到（数据库抖动等）：仍然拒绝，但只是此刻放不了行，
    /// 答可重试的 `SERVICE_UNAVAILABLE`，API 网关据此回 503 而不是 403，与它自己的应用门一致。
    /// 宽松策略下未投影或读不到都放行。
    fn app_gate(app_id: &str, lookup: &AppLookup, policy: AppAccessPolicy) -> Result<()> {
        if lookup.admits_connection(policy) {
            return Ok(());
        }
        let reason = match lookup {
            AppLookup::Known(snapshot) => snapshot.status.as_str(),
            AppLookup::Unknown => "unknown",
            AppLookup::Unavailable => "unavailable",
        };
        if matches!(lookup, AppLookup::Unavailable) {
            tracing::warn!(
                app_id,
                reason,
                policy = policy.as_str(),
                "message rejected for now: app runtime projection unreadable (retryable)"
            );
            return Err(ErrorBuilder::new(
                ErrorCode::ServiceUnavailable,
                "app runtime projection unavailable",
            )
            .build_error());
        }
        tracing::warn!(
            app_id,
            reason,
            policy = policy.as_str(),
            "message rejected: app unavailable"
        );
        Err(ErrorBuilder::new(ErrorCode::PermissionDenied, "APP_UNAVAILABLE").build_error())
    }

    /// 平台代发卡（Capability 的 card post 上下文）的幂等 key，与其他发送分开的命名空间：
    /// `idem-pcard:{app}:{sender}:{conversation}:{client_msg_id}`。用户发送的 key 都以 `idem:`
    /// 开头，任何会话 ID、客户端 ID 都拼不出这个前缀，用户先占同一组 ID 也碰不到代发卡。
    fn card_post_idempotency_key(
        app_id: &str,
        message: &flare_im_core_protocol::common::Message,
    ) -> Option<String> {
        let client_msg_id = message.client_msg_id.trim();
        if client_msg_id.is_empty() {
            return None;
        }
        Some(format!(
            "idem-pcard:{app_id}:{}:{}:{client_msg_id}",
            message.sender_id.trim(),
            message.conversation_id.trim()
        ))
    }

    /// The signed request digest of a platform card post (see
    /// [`flare_im_core_service_kit::plugin_platform::card_post_request_id`]); `None` for any other send.
    fn card_post_fingerprint(ctx: &Ctx) -> Option<String> {
        ctx.get_data::<VerifiedContext>()
            .and_then(|verified| verified.claims())
            .filter(|claims| {
                flare_im_core_service_kit::plugin_platform::is_card_post_context(claims)
            })
            .map(|claims| claims.request_id.clone())
    }

    /// 摄入幂等 key：
    /// - 有可信设备上下文：`idem:{app}:{sender}:device:{device}:{conversation}:{client_msg_id}`。
    /// - 无设备上下文：`idem:{app}:{sender}:{conversation}:{client_msg_id}`。
    /// - 平台代发卡另用 [`Self::card_post_idempotency_key`]。
    ///
    /// client_msg_id 为空 → 无法去重 → None。
    fn idempotency_key(
        app_id: &str,
        device_id: Option<&str>,
        message: &flare_im_core_protocol::common::Message,
    ) -> Option<String> {
        let client_msg_id = message.client_msg_id.trim();
        if client_msg_id.is_empty() {
            return None;
        }
        let conversation_id = message.conversation_id.trim();
        let sender_id = message.sender_id.trim();
        if let Some(device_id) = device_id.map(str::trim).filter(|id| !id.is_empty()) {
            return Some(format!(
                "idem:{app_id}:{sender_id}:device:{device_id}:{conversation_id}:{client_msg_id}"
            ));
        }
        Some(format!(
            "idem:{app_id}:{sender_id}:{conversation_id}:{client_msg_id}"
        ))
    }

    fn validate_send_ack_message_id(message_id: &str) -> Result<&str> {
        let message_id = message_id.trim();
        if message_id.is_empty() {
            return Err(ErrorBuilder::new(
                ErrorCode::InvalidParameter,
                "send_ack message_id is required",
            )
            .build_error());
        }
        Ok(message_id)
    }

    fn validate_batch_send_size(batch_size: usize) -> Result<()> {
        if batch_size > MAX_BATCH_SEND_SIZE {
            return Err(ErrorBuilder::new(
                ErrorCode::InvalidParameter,
                "batch_send_message batch size exceeds limit",
            )
            .param("batch_size", batch_size.to_string())
            .param("max_batch_size", MAX_BATCH_SEND_SIZE.to_string())
            .build_error());
        }
        Ok(())
    }

    fn unsupported_send_ack_error(message_id: &str) -> FlareError {
        ErrorBuilder::new(
            ErrorCode::OperationNotSupported,
            "send_ack durable state update is not implemented",
        )
        .param("message_id", message_id)
        .build_error()
    }

    async fn measure_stage<T, F>(&self, stage: &'static str, future: F) -> Result<T>
    where
        F: Future<Output = Result<T>>,
    {
        let start = Instant::now();
        let result = future.await;
        let outcome = if result.is_ok() { "success" } else { "error" };
        self.metrics
            .observe_send_stage(stage, outcome, start.elapsed());
        result
    }

    fn observe_skipped_stage(&self, stage: &'static str) {
        self.metrics
            .observe_send_stage(stage, "skipped", Duration::ZERO);
    }

    async fn cleanup_wal_after_broker_accept(
        &self,
        submission: crate::domain::aggregate::MessageSubmission,
    ) {
        let permit = self.wal_cleanup_permits.clone().try_acquire_owned();
        let Ok(permit) = permit else {
            let cleanup_start = Instant::now();
            self.remove_wal_after_broker_accept(submission, cleanup_start)
                .await;
            return;
        };

        self.metrics
            .observe_send_stage("wal_cleanup", "scheduled", Duration::ZERO);

        let message_ingest_service = Arc::clone(&self.message_ingest_service);
        let metrics = Arc::clone(&self.metrics);
        tokio::spawn(async move {
            let _permit = permit;
            let cleanup_start = Instant::now();
            remove_wal_after_broker_accept(
                message_ingest_service,
                metrics,
                submission,
                cleanup_start,
            )
            .await;
        });
    }

    async fn remove_wal_after_broker_accept(
        &self,
        submission: crate::domain::aggregate::MessageSubmission,
        cleanup_start: Instant,
    ) {
        remove_wal_after_broker_accept(
            Arc::clone(&self.message_ingest_service),
            Arc::clone(&self.metrics),
            submission,
            cleanup_start,
        )
        .await;
    }

    /// 处理发送消息命令
    ///
    /// # 编排流程
    /// 1. 校验消息
    /// 2. 执行 PreSend Hook
    /// 3. 准备消息提交（不分配序列号）
    /// 4. 确保会话存在
    /// 5. 消息装饰
    /// 6. 分配序列号
    /// 7. 计算持久化模式
    /// 8. 写入最终消息 WAL
    /// 9. 推送消息
    /// 10. broker 接受后清理 WAL
    // The command carries the message body; never let `#[instrument]` record it.
    #[instrument(skip_all, fields(
        request_id = %ctx.request_id(),
        trace_id = %ctx.trace_id(),
        conversation_id = %cmd.conversation_id,
        client_msg_id = %cmd.message.client_msg_id,
        message_type = cmd.message.message_type,
    ))]
    pub async fn handle_send_message(
        &self,
        ctx: &Ctx,
        cmd: SendMessageCommand,
    ) -> Result<SendMessageOutcome> {
        let total_start = Instant::now();
        let sender = cmd.message.sender_id.clone();
        let conversation = cmd.message.conversation_id.clone();
        let client_id = cmd.message.client_msg_id.clone();
        let signed_card = Self::card_post_fingerprint(ctx).is_some();
        let mut result = self.handle_send_message_inner(ctx, cmd).await;
        tracing::trace!(target: "flare_message_ingest::archive_receipt", client_id = %client_id,
            admission_us = total_start.elapsed().as_micros() as u64, "ingest admission duration");
        if let Ok(outcome) = &mut result {
            self.confirm_archive(
                ctx,
                &sender,
                &conversation,
                &client_id,
                signed_card,
                outcome,
            )
            .await;
        }
        match &result {
            Ok(outcome) => {
                self.metrics
                    .observe_send_stage("total", "success", total_start.elapsed());
                self.metrics
                    .record_send_total(durability_label(&outcome.durability), "success");
            }
            Err(error) => {
                self.metrics
                    .observe_send_stage("total", "error", total_start.elapsed());
                self.metrics.record_send_total("unknown", "error");
                tracing::warn!(
                    error = %error,
                    duration_ms = total_start.elapsed().as_millis(),
                    "Message send failed"
                );
            }
        }
        result
    }

    async fn confirm_archive(
        &self,
        ctx: &Ctx,
        sender: &str,
        conversation: &str,
        client_id: &str,
        signed_card: bool,
        outcome: &mut SendMessageOutcome,
    ) {
        match outcome.durability {
            // Older Redis entries may have recorded broker admission as Persisted.
            SendAckDurability::Persisted => outcome.durability = SendAckDurability::BrokerAccepted,
            SendAckDurability::BrokerAccepted | SendAckDurability::WalAccepted => {}
            _ => return,
        }
        let Some((ledger, _)) = &self.idempotency_ledger else {
            return;
        };
        let Some(app) = ctx.app_id() else {
            return;
        };
        let app = flare_im_core_contracts::app::normalize_app_id(app);
        let key = if client_id.is_empty() {
            &outcome.message_id
        } else {
            client_id
        };
        // Bound pool acquisition and all lookups together. On writer lag or a read failure
        // retain the admission stage; a retry can check the same scoped receipt again.
        let lookup = async {
            for delay_ms in [0, 20, 60, 160] {
                if delay_ms > 0 {
                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                }
                if let Some(receipt) = ledger
                    .find_committed(&app, sender, conversation, key)
                    .await?
                {
                    return Ok(Some(receipt));
                }
            }
            Ok::<_, FlareError>(None)
        };
        let start = Instant::now();
        let receipt = tokio::time::timeout(Duration::from_millis(350), lookup).await;
        let status = match receipt {
            Ok(Ok(Some((id, seq))))
                if !id.is_empty()
                    && seq > 0
                    && (!signed_card
                        || (id == outcome.message_id && seq == outcome.conversation_seq)) =>
            {
                outcome.message_id = id;
                outcome.conversation_seq = seq;
                outcome.durability = SendAckDurability::Persisted;
                "confirmed"
            }
            Ok(Ok(_)) => "unconfirmed",
            Ok(Err(_)) => "error",
            Err(_) => "timeout",
        };
        let elapsed = start.elapsed();
        self.metrics
            .observe_send_stage("archive_receipt", status, elapsed);
        tracing::trace!(
            target: "flare_message_ingest::archive_receipt",
            client_id = %client_id,
            elapsed_us = elapsed.as_micros() as u64,
            outcome = status,
            "archive receipt duration"
        );
    }

    async fn handle_send_message_inner(
        &self,
        ctx: &Ctx,
        cmd: SendMessageCommand,
    ) -> Result<SendMessageOutcome> {
        // A revoked app must not bypass admission through idempotency replay.
        // Run the app gate before limiter, WAL, hooks and every dedup path.
        // 应用只来自已验证的上下文；缺失即拒绝，不再按应用 "0" 处理（显式的 "0" 照常）。
        let app_id = ctx
            .app_id()
            .filter(|app_id| !app_id.trim().is_empty())
            .map(str::to_string)
            .ok_or_else(|| {
                ErrorBuilder::new(
                    ErrorCode::InvalidParameter,
                    "app required to send a message",
                )
                .build_error()
            })?;
        let app_lookup = self.app_runtime.lookup(&app_id).await;
        Self::app_gate(&app_id, &app_lookup, self.app_policy)?;
        // 摄入边界幂等：按 client_msg_id 去重重发，闭合"首发成功但 ACK 丢失 → SDK 重试"导致的重复 echo + seq 空洞。
        let device_id = ctx
            .device_id()
            .filter(|device_id| cmd.message.retention_policy.is_none() && !device_id.is_empty());
        let fingerprint = Self::card_post_fingerprint(ctx);
        let idem_key = self.idempotency.as_ref().and_then(|_| match &fingerprint {
            Some(_) => Self::card_post_idempotency_key(&app_id, &cmd.message),
            None => Self::idempotency_key(&app_id, device_id, &cmd.message),
        });
        let fingerprint = fingerprint.unwrap_or_default();

        let reservation = match self
            .begin_idempotent_send(&app_id, &cmd.message, idem_key.as_ref(), fingerprint)
            .await?
        {
            ControlFlow::Break(outcome) => return Ok(outcome),
            ControlFlow::Continue(reservation) => reservation,
        };

        self.check_send_rate_limit(&app_id, &app_lookup, &cmd.message)?;

        let result = self
            .ingest_send_inner(ctx, cmd, &app_id, reservation.as_ref())
            .await;

        if let Some(reservation) = reservation {
            reservation.settle(&result).await;
        }

        result
    }

    /// 回查发送幂等账本。策略判定不需要时直接返回 `None`，不访问 PG（新消息都走这一支）。
    ///
    /// - 命中且会话相同：这是首发的又一次发送，回首发的 `(server_id, conversation_seq, durability)`；
    /// - 命中但会话不同：重发不会换会话，这是 `client_msg_id` 被复用，按新消息处理（Writer 同样照常落库）；
    /// - 读不了账本：回可重试的 `SERVICE_UNAVAILABLE`。这时放行就可能再生成一条重复消息，而客户端稍后
    ///   重发的代价只是这条旧消息晚一点送达。
    async fn replay_from_ledger(
        &self,
        app_id: &str,
        message: &flare_im_core_protocol::common::Message,
    ) -> Result<Option<SendMessageOutcome>> {
        let Some((ledger, policy)) = self.idempotency_ledger.as_ref() else {
            return Ok(None);
        };
        // A retry must not re-create a spent body even when the sender rewrites its clock.
        let reason = if message.retention_policy.is_some() {
            "retained_message"
        } else if let Some(reason) = policy.reason(
            message.created_at,
            flare_im_core_contracts::timestamp::current_millis(),
        ) {
            reason.as_str()
        } else {
            return Ok(None);
        };
        let start = Instant::now();
        // Writer 按归一化后的应用入账（消息头应用经 normalize），这里同样归一。
        let app_id = flare_im_core_contracts::app::normalize_app_id(app_id);
        let found = tokio::time::timeout(
            LEDGER_LOOKUP_TIMEOUT,
            ledger.find(
                &app_id,
                &message.sender_id,
                &message.conversation_id,
                &message.client_msg_id,
            ),
        )
        .await
        .unwrap_or_else(|_| {
            Err(FlareError::system(format!(
                "idempotency ledger lookup timed out after {}ms",
                LEDGER_LOOKUP_TIMEOUT.as_millis()
            )))
        });
        match found {
            Ok(Some(record)) if record.conversation_id == message.conversation_id => {
                self.metrics
                    .observe_send_stage("idempotency_ledger", "replay", start.elapsed());
                tracing::info!(
                    reason,
                    message_id = %record.server_id,
                    conversation_seq = record.conversation_seq,
                    "resend beyond the Redis dedup window replayed from the idempotency ledger"
                );
                Ok(Some(SendMessageOutcome {
                    message_id: record.server_id,
                    conversation_seq: record.conversation_seq,
                    durability: record.durability,
                }))
            }
            Ok(Some(record)) => {
                self.metrics.observe_send_stage(
                    "idempotency_ledger",
                    "other_conversation",
                    start.elapsed(),
                );
                tracing::warn!(
                    reason,
                    ledger_message_id = %record.server_id,
                    "client_msg_id already used by this sender in another conversation; sending as a new message"
                );
                Ok(None)
            }
            Ok(None) => {
                self.metrics
                    .observe_send_stage("idempotency_ledger", "miss", start.elapsed());
                Ok(None)
            }
            Err(error) => {
                self.metrics
                    .observe_send_stage("idempotency_ledger", "error", start.elapsed());
                tracing::warn!(
                    reason,
                    error = %error,
                    "idempotency ledger unavailable for an old resend; asking the client to retry"
                );
                Err(ErrorBuilder::new(
                    ErrorCode::ServiceUnavailable,
                    "idempotency ledger unavailable; retry shortly",
                )
                .build_error())
            }
        }
    }

    async fn ingest_send_inner(
        &self,
        ctx: &Ctx,
        cmd: SendMessageCommand,
        app_id: &str,
        reservation: Option<&IdempotencyReservation>,
    ) -> Result<SendMessageOutcome> {
        let app_id = app_id.to_string();
        let message = message_with_burn_policy(cmd)?;

        // 1. 校验消息
        self.measure_stage(
            "validate",
            self.message_ingest_service
                .validate_message(ctx, &app_id, &message),
        )
        .await?;

        let retention_policy = message.retention_policy.clone();
        let message = self.run_pre_send_stage(ctx, message, &app_id).await?;

        // 3. 准备消息提交。此阶段只填充默认值/server_id/timeline，不分配 seq；
        // seq 在 ensure/decorate 成功后再分配，减少失败路径制造会话序列空洞。
        let mut submission = self
            .measure_stage(
                "prepare",
                self.message_ingest_service.prepare_submission(message),
            )
            .await?;

        self.ensure_conversation_stage(ctx, &submission.message, &app_id)
            .await?;

        // 5. 消息装饰
        submission.message = self
            .measure_stage(
                "decorate",
                self.message_ingest_service
                    .decorate_message(submission.message.clone()),
            )
            .await?;

        let retained = self
            .message_ingest_service
            .take_retained_content(
                ctx,
                &mut submission.message,
                retention_policy.as_ref(),
                reservation.map(|slot| slot.key.as_str()),
            )
            .await?;

        // 6. 分配会话序列号。必须在 WAL/MQ 前完成，但应晚于可能失败且不需要 seq 的前置阶段。
        let (submission, profile) = self
            .measure_stage(
                "allocate_seq",
                self.message_ingest_service
                    .allocate_seq_for_submission(ctx, &app_id, submission),
            )
            .await?;

        // 7. 计算最终持久化模式。WAL 必须在最终消息成形之后写入，便于失败恢复重放。
        let persistence_mode = persistence_mode_for(&profile, &submission.message);

        // 8. 写入 WAL。只要进入持久化主队列，就先落 WAL；push-only 不承诺离线恢复。
        self.measure_stage(
            "wal_write",
            self.message_ingest_service.write_wal_if_needed(
                ctx,
                &submission,
                &profile,
                persistence_mode,
                &app_id,
                retained.as_ref(),
            ),
        )
        .await?;
        drop(retained);

        let durability = send_ack_durability(&profile, &persistence_mode);
        // WAL 已写入：从这里起显式路径一定回成功（发布失败也回 WalAccepted，靠重放恢复），
        // 结果已确定。此后被取消，占位按这个结果提交，重发拿回同一个 server_id 与 seq。
        if let (Some(reservation), Some(outcome)) = (
            reservation,
            recoverable_publish_failure_outcome(&submission, durability),
        ) {
            reservation.mark_accepted(&outcome);
        }

        // 9. 推送消息
        if let Some(outcome) = self
            .publish_after_wal(ctx, &submission, &profile, persistence_mode, durability)
            .await?
        {
            return Ok(outcome);
        }
        let outcome = SendMessageOutcome {
            message_id: submission.message_id.clone(),
            conversation_seq: submission.message.conversation_seq,
            durability,
        };
        if let Some(reservation) = reservation {
            reservation.mark_accepted(&outcome);
        }
        // 只在 broker 确认后计：发布失败回 WalAccepted 的消息由 WAL 重放补发，计在 writer 的
        // `messages.persisted` 里，这里不重复计。
        self.usage
            .message_accepted(&app_id, usage_category(&profile));

        // 10. broker 已确认接受后，主队列成为恢复来源，可以清理发送侧 WAL。
        // 清理失败只会增加一次未来重放/去重成本，不能让已被 broker 接受的发送变成失败。
        if durability != SendAckDurability::TransientAccepted {
            self.cleanup_wal_after_broker_accept(submission.clone())
                .await;
        } else {
            self.observe_skipped_stage("wal_cleanup");
        }

        Ok(outcome)
    }

    /// 发送系统消息
    #[instrument(skip_all, fields(
        request_id = %ctx.request_id(),
        trace_id = %ctx.trace_id(),
        conversation_id = %cmd.conversation_id,
        client_msg_id = %cmd.message.client_msg_id,
        message_type = cmd.message.message_type,
    ))]
    pub async fn send_system_message(
        &self,
        ctx: &Ctx,
        cmd: SendSystemMessageCommand,
    ) -> Result<String> {
        let send_cmd = SendMessageCommand {
            message: cmd.message,
            conversation_id: cmd.conversation_id,
        };
        let outcome = self.handle_send_message(ctx, send_cmd).await?;
        Ok(outcome.message_id)
    }

    #[instrument(skip_all, fields(batch_size = messages.len()))]
    pub async fn batch_send_message(
        &self,
        ctx: &Ctx,
        messages: Vec<SendMessageCommand>,
    ) -> Result<Vec<Result<SendMessageOutcome>>> {
        if messages.is_empty() {
            return Ok(Vec::new());
        }
        Self::validate_batch_send_size(messages.len())?;

        self.metrics.observe_batch_size(messages.len());

        let concurrency = messages.len().clamp(1, MAX_BATCH_SEND_CONCURRENCY);
        let results = stream::iter(messages.into_iter())
            .map(|cmd| async move { self.handle_send_message(ctx, cmd).await })
            .buffered(concurrency)
            .collect::<Vec<_>>()
            .await;

        Ok(results)
    }

    #[instrument(skip(self, ctx))]
    pub async fn send_ack(&self, ctx: &Ctx, message_id: &str) -> Result<()> {
        let message_id = Self::validate_send_ack_message_id(message_id)?;
        let _ = ctx;
        Err(Self::unsupported_send_ack_error(message_id))
    }

    #[instrument(skip_all, fields(data_len = data.len()))]
    pub async fn send_custom_data(&self, ctx: &Ctx, data: Vec<u8>) -> Result<()> {
        let _ = (ctx, data);
        Ok(())
    }
}

/// 消息体 attributes 中声明应用的键（入口的签名校验同样检查这两个键）。
const MESSAGE_APP_ATTRIBUTES: [&str; 2] = ["app_id", "x-app-id"];

/// attributes 里的应用声明必须与发送上下文的应用一致：Storage Writer 曾按 `app_id`
/// 选择落库应用，PreSend Hook 又能整体改写 attributes（W11-T）。
fn ensure_app_attributes_match(
    message: &flare_im_core_protocol::common::Message,
    app_id: &str,
) -> Result<()> {
    for key in MESSAGE_APP_ATTRIBUTES {
        if message
            .attributes
            .get(key)
            .is_some_and(|declared| declared != app_id)
        {
            return Err(ErrorBuilder::new(
                ErrorCode::PermissionDenied,
                "message attributes declare another app",
            )
            .param("attribute", key)
            .build_error());
        }
    }
    Ok(())
}

async fn remove_wal_after_broker_accept(
    message_ingest_service: Arc<MessageIngestService>,
    metrics: Arc<MessageOrchestratorMetrics>,
    submission: crate::domain::aggregate::MessageSubmission,
    cleanup_start: Instant,
) {
    if let Err(error) = message_ingest_service
        .remove_wal_after_broker_accept(&submission)
        .await
    {
        metrics.observe_send_stage("wal_cleanup", "error_ignored", cleanup_start.elapsed());
        tracing::warn!(
            message_id = %submission.message_id,
            conversation_id = %submission.message.conversation_id,
            error = %error,
            "Failed to remove WAL after broker accept; keeping entry for recovery/dedup"
        );
    } else {
        metrics.observe_send_stage("wal_cleanup", "success", cleanup_start.elapsed());
    }
}

async fn apply_stage_timeout<T, F>(
    stage: &'static str,
    timeout: Option<Duration>,
    future: F,
) -> Result<T>
where
    F: Future<Output = Result<T>>,
{
    let Some(timeout) = timeout else {
        return future.await;
    };
    match tokio::time::timeout(timeout, future).await {
        Ok(result) => result,
        Err(_) => Err(stage_timeout_error(stage, timeout)),
    }
}

fn stage_timeout_error(stage: &'static str, timeout: Duration) -> FlareError {
    ErrorBuilder::new(ErrorCode::OperationTimeout, "message send stage timed out")
        .param("stage", stage)
        .param("timeout_ms", timeout.as_millis().to_string())
        .build_error()
}

/// 摄入幂等占位的守卫：`begin` 占位成功后，保证每条退出路径都释放或提交占位。
///
/// 发送处理可能在提交或回滚之前被取消：调用方断开、上游超时、停机时入口与本服务一起停止
/// （W6-S2 F3）。占位不释放的话，同一 `client_msg_id` 的重发在占位 TTL（默认 180 s）内都得到
/// `duplicate send in progress`。守卫被丢弃时若还没结算，就按显式路径在同一阶段会做的收尾：
/// 已经到达确定结果的（WAL 已写入，或已发布）提交该结果，重发拿回同一个 server_id 与 seq；
/// 否则回滚，重发重新处理，与显式失败相同。丢弃时只能另起任务做 Redis 调用，进程同时退出时
/// 这次收尾可能来不及，占位就留到 TTL 到期。
struct IdempotencyReservation {
    store: Arc<dyn crate::domain::ports::IngestIdempotencyStore>,
    key: String,
    /// [`crate::domain::ports::IdempotentRecord::fingerprint`] of this send.
    fingerprint: String,
    state: std::sync::Mutex<ReservationState>,
}

enum ReservationState {
    /// 已占位，还没有确定的结果：取消时回滚。
    Reserved,
    /// 结果已确定：取消时提交它。
    Accepted(crate::domain::ports::IdempotentRecord),
    /// 已显式结算完毕。
    Settled,
}

impl IdempotencyReservation {
    fn new(
        store: Arc<dyn crate::domain::ports::IngestIdempotencyStore>,
        key: &str,
        fingerprint: String,
    ) -> Self {
        Self {
            store,
            key: key.to_string(),
            fingerprint,
            state: std::sync::Mutex::new(ReservationState::Reserved),
        }
    }

    fn replace_state(&self, next: ReservationState) -> ReservationState {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        std::mem::replace(&mut *state, next)
    }

    /// 发送已到达确定结果：此后被取消就提交它。
    fn mark_accepted(&self, outcome: &SendMessageOutcome) {
        self.replace_state(ReservationState::Accepted(record_of(
            outcome,
            &self.fingerprint,
        )));
    }

    /// 显式结算：成功提交结果，失败回滚。结算途中被取消，由 `Drop` 重做同一件事。
    async fn settle(self, result: &Result<SendMessageOutcome>) {
        match result {
            Ok(outcome) => {
                let record = record_of(outcome, &self.fingerprint);
                self.replace_state(ReservationState::Accepted(record.clone()));
                if let Err(error) = self.store.commit(&self.key, &record).await {
                    // commit 失败只削弱后续去重能力，不影响本次已 durable 的发送。
                    tracing::warn!(key = %self.key, error = %error, "ingest idempotency commit failed");
                }
            }
            // 失败：清除占位，让后续重试可干净地重新处理（否则重试会被误判为 InFlight 直到 TTL）。
            Err(_) => {
                self.replace_state(ReservationState::Reserved);
                let _ = self.store.rollback(&self.key).await;
            }
        }
        self.replace_state(ReservationState::Settled);
    }
}

impl Drop for IdempotencyReservation {
    fn drop(&mut self) {
        let state = self.replace_state(ReservationState::Settled);
        if matches!(state, ReservationState::Settled) {
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            tracing::warn!(
                key = %self.key,
                "send cancelled outside a runtime; idempotency reservation kept until its TTL"
            );
            return;
        };
        let store = Arc::clone(&self.store);
        let key = std::mem::take(&mut self.key);
        runtime.spawn(async move {
            match state {
                ReservationState::Accepted(record) => {
                    tracing::info!(
                        key = %key,
                        message_id = %record.server_id,
                        "send cancelled after acceptance; committing its idempotency result"
                    );
                    if let Err(error) = store.commit(&key, &record).await {
                        tracing::warn!(key = %key, error = %error, "ingest idempotency commit failed");
                    }
                }
                ReservationState::Reserved => {
                    tracing::info!(
                        key = %key,
                        "send cancelled before acceptance; releasing its idempotency reservation"
                    );
                    if let Err(error) = store.rollback(&key).await {
                        tracing::warn!(key = %key, error = %error, "ingest idempotency rollback failed");
                    }
                }
                ReservationState::Settled => {}
            }
        });
    }
}

/// The rules a PreSend hook's draft must still obey. Hooks run after the identity check
/// and may rewrite the content, the conversation and the attributes (an app's own webhook or
/// gRPC hook among them), so the entry rules are applied again to the message they return:
///
/// - A platform card post (`card_post`, the message exactly as its signed context authorized it)
///   is not rewritable: a hook may only let it through or refuse it, and whatever it changed is
///   dropped in favour of the signed message. Dropping rather than refusing, because the hook
///   pipeline itself rewrites the attribute bag of every message it runs on, and a policy hook that
///   rewrites text (a word filter) must not turn every card into a refusal.
/// - Any other message keeps its conversation (a hook moving it would deliver it where its sender
///   was never checked) and must not have become a plugin card ([`PLUGIN_CARD_PLATFORM_ONLY`]).
///
/// [`PLUGIN_CARD_PLATFORM_ONLY`]: flare_im_core_service_kit::plugin_platform::PLUGIN_CARD_PLATFORM_ONLY
fn after_pre_send(
    hooked: flare_im_core_protocol::common::Message,
    card_post: Option<flare_im_core_protocol::common::Message>,
    conversation_id: &str,
) -> Result<flare_im_core_protocol::common::Message> {
    use flare_im_core_service_kit::plugin_platform;
    if let Some(signed) = card_post {
        return Ok(signed);
    }
    if hooked.conversation_id != conversation_id {
        return Err(ErrorBuilder::new(
            ErrorCode::PermissionDenied,
            "a pre-send hook may not move a message to another conversation",
        )
        .build_error());
    }
    if plugin_platform::message_claims_plugin_card(&hooked) {
        return Err(ErrorBuilder::new(
            ErrorCode::PermissionDenied,
            plugin_platform::PLUGIN_CARD_PLATFORM_ONLY,
        )
        .details("a pre-send hook may not turn a message into a plugin card")
        .build_error());
    }
    Ok(hooked)
}

fn record_of(
    outcome: &SendMessageOutcome,
    fingerprint: &str,
) -> crate::domain::ports::IdempotentRecord {
    crate::domain::ports::IdempotentRecord {
        server_id: outcome.message_id.clone(),
        conversation_seq: outcome.conversation_seq,
        durability: outcome.durability,
        fingerprint: fingerprint.to_owned(),
    }
}

fn send_ack_durability(
    profile: &crate::domain::aggregate::MessageProfile,
    persistence_mode: &PersistenceMode,
) -> SendAckDurability {
    if persistence_mode.should_push_only(profile.is_temporary()) {
        SendAckDurability::TransientAccepted
    } else {
        SendAckDurability::BrokerAccepted
    }
}

/// `messages.accepted` 的类别维度（封闭取值）。
fn usage_category(profile: &crate::domain::aggregate::MessageProfile) -> &'static str {
    if profile.is_temporary() {
        "temporary"
    } else if profile.is_notification() {
        "notification"
    } else if profile.is_operation() {
        "operation"
    } else {
        "normal"
    }
}

fn recoverable_publish_failure_outcome(
    submission: &crate::domain::aggregate::MessageSubmission,
    durability: SendAckDurability,
) -> Option<SendMessageOutcome> {
    if durability == SendAckDurability::TransientAccepted {
        return None;
    }

    Some(SendMessageOutcome {
        message_id: submission.message_id.clone(),
        conversation_seq: submission.message.conversation_seq,
        durability: SendAckDurability::WalAccepted,
    })
}

fn durability_label(durability: &SendAckDurability) -> &'static str {
    match durability {
        SendAckDurability::Unspecified => "unspecified",
        SendAckDurability::WalAccepted => "wal_accepted",
        SendAckDurability::BrokerAccepted => "broker_accepted",
        SendAckDurability::Persisted => "persisted",
        SendAckDurability::TransientAccepted => "transient_accepted",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn send_ack_rejects_empty_message_id() {
        let err = MessageIngestHandler::validate_send_ack_message_id("  ").unwrap_err();

        assert_eq!(err.code(), Some(ErrorCode::InvalidParameter));
        assert!(err.reason().contains("message_id"));
    }

    #[test]
    fn send_ack_without_durable_ack_store_is_explicitly_unsupported() {
        let err = MessageIngestHandler::unsupported_send_ack_error("msg-1");

        assert_eq!(err.code(), Some(ErrorCode::OperationNotSupported));
        assert!(err.reason().contains("send_ack"));
    }

    #[test]
    fn batch_send_size_accepts_configured_limit() {
        MessageIngestHandler::validate_batch_send_size(MAX_BATCH_SEND_SIZE)
            .expect("limit should be accepted");
    }

    #[test]
    fn batch_send_size_rejects_oversized_request() {
        let err = MessageIngestHandler::validate_batch_send_size(MAX_BATCH_SEND_SIZE + 1)
            .expect_err("oversized batch should fail");

        assert_eq!(err.code(), Some(ErrorCode::InvalidParameter));
        assert!(err.reason().contains("batch size"));
    }

    #[test]
    fn idempotency_key_is_scoped_by_conversation() {
        let mut first = flare_im_core_protocol::common::Message {
            conversation_id: "conv-a".to_string(),
            sender_id: "sender-1".to_string(),
            client_msg_id: "client-1".to_string(),
            ..Default::default()
        };
        let mut second = first.clone();
        second.conversation_id = "conv-b".to_string();

        assert_eq!(
            MessageIngestHandler::idempotency_key("app-1", None, &first).as_deref(),
            Some("idem:app-1:sender-1:conv-a:client-1")
        );
        assert_ne!(
            MessageIngestHandler::idempotency_key("app-1", None, &first),
            MessageIngestHandler::idempotency_key("app-1", None, &second)
        );

        first.client_msg_id = " ".to_string();
        assert_eq!(
            MessageIngestHandler::idempotency_key("app-1", None, &first),
            None
        );
    }

    #[test]
    fn idempotency_key_is_scoped_by_trusted_device_when_available() {
        let message = flare_im_core_protocol::common::Message {
            conversation_id: "conv-a".to_string(),
            sender_id: "sender-1".to_string(),
            client_msg_id: "client-1".to_string(),
            ..Default::default()
        };

        assert_eq!(
            MessageIngestHandler::idempotency_key("app-1", Some("device-a"), &message).as_deref(),
            Some("idem:app-1:sender-1:device:device-a:conv-a:client-1")
        );
        assert_ne!(
            MessageIngestHandler::idempotency_key("app-1", Some("device-a"), &message),
            MessageIngestHandler::idempotency_key("app-1", Some("device-b"), &message)
        );
        assert_eq!(
            MessageIngestHandler::idempotency_key("app-1", Some("  "), &message).as_deref(),
            Some("idem:app-1:sender-1:conv-a:client-1")
        );
    }

    #[test]
    fn durable_publish_failure_returns_wal_accepted_outcome() {
        let submission = crate::domain::aggregate::MessageSubmission {
            message: flare_im_core_protocol::common::Message {
                conversation_id: "conv-1".to_string(),
                conversation_seq: 42,
                ..Default::default()
            },
            message_id: "msg-1".to_string(),
            timeline: Default::default(),
        };

        let outcome =
            recoverable_publish_failure_outcome(&submission, SendAckDurability::Persisted)
                .expect("durable messages should recover through WAL replay");

        assert_eq!(outcome.message_id, "msg-1");
        assert_eq!(outcome.conversation_seq, 42);
        assert_eq!(outcome.durability, SendAckDurability::WalAccepted);
    }

    #[test]
    fn transient_publish_failure_is_not_recovered_by_wal() {
        let submission = crate::domain::aggregate::MessageSubmission {
            message: flare_im_core_protocol::common::Message {
                conversation_id: "conv-1".to_string(),
                conversation_seq: 7,
                ..Default::default()
            },
            message_id: "msg-1".to_string(),
            timeline: Default::default(),
        };

        assert!(
            recoverable_publish_failure_outcome(&submission, SendAckDurability::TransientAccepted)
                .is_none()
        );
    }

    fn known(status: flare_im_core_contracts::domain::app::AppStatus) -> AppLookup {
        AppLookup::Known(Arc::new(
            flare_im_core_contracts::domain::app::AppRuntimeSnapshot {
                app_id: "app-a".to_string(),
                status,
                quota: Default::default(),
                version: 1,
            },
        ))
    }

    /// 停用 / 删除中的应用、严格策略下没有投影的应用：确定的应用结论，`APP_UNAVAILABLE`。
    #[test]
    fn app_gate_rejects_unavailable_apps_with_a_typed_reason() {
        use flare_im_core_contracts::domain::app::AppStatus;
        for (lookup, policy) in [
            (known(AppStatus::Suspended), AppAccessPolicy::Lenient),
            (known(AppStatus::Suspended), AppAccessPolicy::Strict),
            (known(AppStatus::Deleting), AppAccessPolicy::Strict),
            (AppLookup::Unknown, AppAccessPolicy::Strict),
        ] {
            let err = MessageIngestHandler::app_gate("app-a", &lookup, policy)
                .expect_err("unavailable app must be rejected");
            assert_eq!(err.code(), Some(ErrorCode::PermissionDenied), "{policy:?}");
            assert_eq!(err.reason(), "APP_UNAVAILABLE", "{policy:?}");
        }
    }

    /// 严格策略下投影读不到：仍然拒绝，但按可重试的服务不可用答，不是 `APP_UNAVAILABLE`——
    /// 后者经 API 网关是确定的 403，客户端会当成应用被停用。
    #[test]
    fn app_gate_reports_a_projection_outage_as_retryable() {
        let err = MessageIngestHandler::app_gate(
            "app-a",
            &AppLookup::Unavailable,
            AppAccessPolicy::Strict,
        )
        .expect_err("strict policy fails closed while the projection is unreadable");

        assert_eq!(err.code(), Some(ErrorCode::ServiceUnavailable));
        assert!(
            !err.reason().contains("APP_UNAVAILABLE"),
            "{}",
            err.reason()
        );
    }

    #[test]
    fn app_attributes_must_match_the_send_app() {
        let mut message = flare_im_core_protocol::common::Message::default();
        assert!(ensure_app_attributes_match(&message, "app-a").is_ok());
        for key in MESSAGE_APP_ATTRIBUTES {
            message.attributes.clear();
            message.attributes.insert(key.into(), "app-a".into());
            assert!(ensure_app_attributes_match(&message, "app-a").is_ok());
            message.attributes.insert(key.into(), "app-b".into());
            let err = ensure_app_attributes_match(&message, "app-a").unwrap_err();
            assert_eq!(err.code(), Some(ErrorCode::PermissionDenied), "{key}");
        }
        message.attributes.clear();
        message.attributes.insert("app_id".into(), "0".into());
        assert!(ensure_app_attributes_match(&message, "0").is_ok());
    }

    #[test]
    fn app_gate_admits_active_and_lenient_cases() {
        use flare_im_core_contracts::domain::app::AppStatus;
        for (lookup, policy) in [
            (known(AppStatus::Active), AppAccessPolicy::Strict),
            (AppLookup::Unknown, AppAccessPolicy::Lenient),
            (AppLookup::Unavailable, AppAccessPolicy::Lenient),
        ] {
            MessageIngestHandler::app_gate("app-a", &lookup, policy)
                .unwrap_or_else(|err| panic!("{policy:?}: {err}"));
        }
    }

    #[tokio::test]
    async fn stage_timeout_returns_operation_timeout() {
        let result: Result<()> =
            apply_stage_timeout("mq_publish", Some(Duration::from_millis(1)), async {
                tokio::time::sleep(Duration::from_millis(25)).await;
                Ok(())
            })
            .await;

        let err = result.expect_err("slow stage should time out");
        assert_eq!(err.code(), Some(ErrorCode::OperationTimeout));
        assert!(err.reason().contains("timed out"));
    }
}
