//! 消息持久化领域服务
//!
//! 单一职责：消息与操作消息的存储。不负责会话更新、未读数、游标、媒体校验等（由会话服务/编排层负责）。

use std::sync::Arc;

use flare_im_core_contracts::Ctx;
use flare_im_core_contracts::message::retention_mode_enabled;
use flare_im_core_contracts::tenant::normalize_optional_tenant_id;
use flare_im_core_contracts::tenant::normalize_tenant_id;
use flare_im_core_contracts::timeline::extract_timeline_from_extra;
use flare_im_core_contracts::timestamp::current_millis;
use flare_im_core_service_kit::metrics::StorageWriterMetrics;
use flare_im_core_usage::UsageRecorder;
use flare_im_server_runtime::error::{ErrorCode, Result, map_infra_error};
use flare_im_server_runtime::flare_err;
use tracing::{instrument, warn};

use crate::domain::aggregate::{
    Event, EventPayload, EventType, PersistenceResult, PreparedMessage,
};
use crate::domain::events::{AckEvent, AckStatus};
use crate::domain::{
    AckPublisher, ArchiveOutcome, ArchiveStoreRepository, EventStreamRepository,
    HotCacheRepository, MessageWriteLedgerRepository, MessageWriteStage,
    PluginEntityBindingRepository, WalCleanupRepository,
};

/// 消息持久化领域服务
///
/// 只做：归档账本 → 事件流 → 热缓存(可选) → ACK → WAL 清理(可选)
///
/// 使用泛型参数而非 trait objects，符合 Rust 2024 规范
pub struct MessagePersistenceDomainService<H, A, E, W, P>
where
    H: HotCacheRepository + Send + Sync,
    A: ArchiveStoreRepository + Send + Sync,
    E: EventStreamRepository + Send + Sync,
    W: WalCleanupRepository + Send + Sync,
    P: AckPublisher + Send + Sync,
{
    hot_cache_repo: Option<Arc<H>>,
    archive_repo: Option<Arc<A>>,
    event_stream_repo: Option<Arc<E>>,
    wal_cleanup_repo: Option<Arc<W>>,
    ack_publisher: Option<Arc<P>>,
    write_ledger_repo: Option<Arc<dyn MessageWriteLedgerRepository>>,
    metrics: Option<Arc<StorageWriterMetrics>>,
    /// 用量计数点（`messages.persisted`）：新消息提交后按租户计；去重命中的不计。
    usage: UsageRecorder,
    /// 插件卡片的实体绑定登记（归档之后、确认之前）；没有时插件卡片不绑定实体。
    plugin_entity_bindings: Option<Arc<dyn PluginEntityBindingRepository>>,
}

impl<H, A, E, W, P> MessagePersistenceDomainService<H, A, E, W, P>
where
    H: HotCacheRepository + Send + Sync,
    A: ArchiveStoreRepository + Send + Sync,
    E: EventStreamRepository + Send + Sync,
    W: WalCleanupRepository + Send + Sync,
    P: AckPublisher + Send + Sync,
{
    pub fn new(
        hot_cache_repo: Option<Arc<H>>,
        archive_repo: Option<Arc<A>>,
        event_stream_repo: Option<Arc<E>>,
        wal_cleanup_repo: Option<Arc<W>>,
        ack_publisher: Option<Arc<P>>,
    ) -> Self {
        Self {
            hot_cache_repo,
            archive_repo,
            event_stream_repo,
            wal_cleanup_repo,
            ack_publisher,
            write_ledger_repo: None,
            metrics: None,
            usage: UsageRecorder::disabled(),
            plugin_entity_bindings: None,
        }
    }

    pub fn with_plugin_entity_bindings(
        mut self,
        plugin_entity_bindings: Option<Arc<dyn PluginEntityBindingRepository>>,
    ) -> Self {
        self.plugin_entity_bindings = plugin_entity_bindings;
        self
    }

    /// 登记已归档消息里插件卡片的实体绑定。只是插件状态发布的前提，不影响消息本身：失败只记 WARN
    /// 与计数（`storage_writer_persist_total{path="plugin_entity_binding",result="error"}`），消息照常确认；
    /// 该实体此后的共享状态发布会因未绑定被拒绝（插件调用本身不受影响）。
    async fn register_plugin_entity_bindings(
        &self,
        ctx: &Ctx,
        messages: &[crate::domain::aggregate::Message],
    ) {
        let Some(bindings) = &self.plugin_entity_bindings else {
            return;
        };
        let mut by_tenant: std::collections::BTreeMap<
            String,
            Vec<crate::domain::aggregate::Message>,
        > = Default::default();
        for message in messages {
            if let Ok(tenant_id) = prepared_tenant_id(message) {
                by_tenant
                    .entry(tenant_id)
                    .or_default()
                    .push(message.clone());
            }
        }
        for (tenant_id, messages) in by_tenant {
            match bindings.register(ctx, &tenant_id, &messages).await {
                Ok(0) => {}
                Ok(registered) => {
                    tracing::debug!(tenant_id = %tenant_id, registered, "plugin entity bindings registered");
                    if let Some(metrics) = &self.metrics {
                        metrics.record_storage_persist("plugin_entity_binding", "ok");
                    }
                }
                Err(error) => {
                    if let Some(metrics) = &self.metrics {
                        metrics.record_storage_persist("plugin_entity_binding", "error");
                    }
                    warn!(
                        error = ?error,
                        tenant_id = %tenant_id,
                        batch_size = messages.len(),
                        "plugin entity binding registration failed after durable message write"
                    );
                }
            }
        }
    }

    pub fn with_write_ledger_repo(
        mut self,
        write_ledger_repo: Option<Arc<dyn MessageWriteLedgerRepository>>,
    ) -> Self {
        self.write_ledger_repo = write_ledger_repo;
        self
    }

    pub fn with_usage(mut self, usage: UsageRecorder) -> Self {
        self.usage = usage;
        self
    }

    pub fn with_metrics(mut self, metrics: Option<Arc<StorageWriterMetrics>>) -> Self {
        self.metrics = metrics;
        self
    }

    /// 准备消息（从 MqEnvelope 解析后的命令）
    pub fn prepare_message(
        &self,
        request: crate::application::commands::ProcessStoreMessageCommand,
    ) -> Result<PreparedMessage> {
        let conversation_id = if request.conversation_id.is_empty() {
            request
                .message
                .as_ref()
                .map(|m| m.conversation_id.clone())
                .unwrap_or_default()
        } else {
            request.conversation_id.clone()
        };

        let mut message = request
            .message
            .ok_or_else(|| flare_err!(ErrorCode::InvalidParameter, "missing message payload"))?;

        // 落库租户只取命令上的租户（消费者按生产方写的消息头填）；消息体 attributes（即
        // `extra`）里的租户字段是发送方提交的数据，不作租户来源，也不再兜底成 "0"。
        let tenant_id = request
            .tenant
            .as_ref()
            .and_then(|tenant| normalize_optional_tenant_id(Some(&tenant.tenant_id)))
            .ok_or_else(|| {
                flare_err!(
                    ErrorCode::InvalidParameter,
                    "stored message has no tenant from its envelope headers"
                )
            })?;
        if message.conversation_id.is_empty() {
            message.conversation_id = conversation_id.clone();
        }
        pin_message_tenant(&mut message, &tenant_id);
        if message.server_id.is_empty() {
            return Err(flare_err!(
                ErrorCode::InvalidParameter,
                "Message server_id cannot be empty"
            ));
        }

        // 与 proto MessageStatus 语义对齐：Created=1, Sent=2
        if message.status == 1 || message.status == 0 {
            message.status = 2;
        }
        if let Some(policy) = message.retention_policy.as_ref() {
            if retention_mode_enabled(policy.mode)
                && policy
                    .expire_after_seconds
                    .is_some_and(|seconds| seconds <= 0)
            {
                return Err(flare_err!(
                    ErrorCode::InvalidParameter,
                    "expire_after_seconds must be positive when retention is enabled"
                ));
            }
        }

        let mut timeline = extract_timeline_from_extra(&request.metadata, current_millis());
        timeline.persisted_ts = Some(current_millis());

        Ok(PreparedMessage {
            conversation_id,
            message_id: message.server_id.clone(),
            message,
            timeline,
            sync: request.sync,
        })
    }

    fn ledger_tenant_id(prepared: &PreparedMessage) -> Result<String> {
        prepared_tenant_id(&prepared.message)
    }

    async fn record_write_stage_owned(
        repo: Arc<dyn MessageWriteLedgerRepository>,
        metrics: Option<Arc<StorageWriterMetrics>>,
        ctx: Ctx,
        tenant_id: String,
        message_id: String,
        stage: MessageWriteStage,
        error: Option<String>,
    ) {
        if let Err(err) = repo
            .mark_stage(&ctx, &tenant_id, &message_id, stage, error.as_deref())
            .await
        {
            if let Some(metrics) = &metrics {
                metrics.record_ledger_transition(stage.as_str(), "error");
            }
            warn!(
                error = ?err,
                tenant_id = %tenant_id,
                message_id = %message_id,
                stage = %stage.as_str(),
                "Message write ledger stage update failed"
            );
        } else if let Some(metrics) = &metrics {
            metrics.record_ledger_transition(stage.as_str(), "success");
        }
    }

    async fn record_write_stage(
        &self,
        ctx: &Ctx,
        tenant_id: &str,
        message_id: &str,
        stage: MessageWriteStage,
        error: Option<&str>,
    ) {
        let Some(repo) = &self.write_ledger_repo else {
            return;
        };

        Self::record_write_stage_owned(
            Arc::clone(repo),
            self.metrics.clone(),
            Arc::clone(ctx),
            tenant_id.to_string(),
            message_id.to_string(),
            stage,
            error.map(ToOwned::to_owned),
        )
        .await;
    }

    fn record_write_stage_best_effort(
        &self,
        ctx: &Ctx,
        tenant_id: &str,
        message_id: &str,
        stage: MessageWriteStage,
    ) {
        let _ = (ctx, tenant_id, message_id);
        if let Some(metrics) = &self.metrics {
            metrics.record_ledger_transition(stage.as_str(), "skipped_hot_path");
        }
    }

    fn record_hot_cache_failure(&self) {
        if let Some(metrics) = &self.metrics {
            metrics.record_storage_persist("hot_cache", "error");
        }
    }

    /// 发送幂等账本的结论：判为重复的每条记 WARN 与计数
    /// （`storage_writer_persist_total{path="idempotency_ledger",result="duplicate_skipped"}`），
    /// `client_msg_id` 跨会话复用的计 `result="client_msg_id_reused"`。
    fn observe_ledger_outcome(&self, prepared: &[PreparedMessage], outcome: &ArchiveOutcome) {
        for duplicate in &outcome.duplicates {
            let message = prepared
                .iter()
                .find(|message| message.message_id == duplicate.server_id);
            warn!(
                message_id = %duplicate.server_id,
                original_message_id = %duplicate.original_server_id,
                conversation_id = message.map(|m| m.conversation_id.as_str()).unwrap_or_default(),
                client_msg_id = message.map(|m| m.message.client_msg_id.as_str()).unwrap_or_default(),
                "duplicate send skipped by the idempotency ledger: the same client message is already stored"
            );
            if let Some(metrics) = &self.metrics {
                metrics.record_storage_persist("idempotency_ledger", "duplicate_skipped");
            }
        }
    }

    fn durable_messages(
        &self,
        prepared: &[PreparedMessage],
        outcome: &ArchiveOutcome,
    ) -> Result<Vec<crate::domain::aggregate::Message>> {
        let mut messages = Vec::new();
        let mut seen = std::collections::HashSet::new();
        // shortcut: usage is an in-process counter; durable exactly-once billing needs a ledger consumer.
        for prepared in prepared {
            if outcome.is_duplicate(&prepared.message_id) {
                continue;
            }
            let tenant_id = Self::ledger_tenant_id(prepared)?;
            if !seen.insert((tenant_id.clone(), prepared.message_id.clone())) {
                continue;
            }
            if !outcome.was_archived(&prepared.message_id) {
                self.usage.messages_persisted(&tenant_id, 1);
            }
            messages.push(prepared.message.clone());
        }
        Ok(messages)
    }

    /// 持久化单条：归档 + 事件流(供 Sync) + 热缓存投影(可选)
    ///
    /// 重试必须补齐事件流后才能确认；归档账本负责防止第二次插入。
    #[instrument(skip(self, ctx, prepared), fields(message_id = %prepared.message_id))]
    pub async fn persist_message(
        &self,
        ctx: &Ctx,
        prepared: PreparedMessage,
    ) -> Result<ArchiveOutcome> {
        Box::pin(self.persist_batch(ctx, vec![prepared])).await
    }

    /// 批量持久化
    ///
    /// 同一 server_id 的重投补齐事件流；账本确认的另一条发送不产生第二条事件。
    #[instrument(skip(self, ctx, prepared), fields(batch_size = prepared.len()))]
    pub async fn persist_batch(
        &self,
        ctx: &Ctx,
        prepared: Vec<PreparedMessage>,
    ) -> Result<ArchiveOutcome> {
        // batch_size 这个指标以前只有声明没有写入路径：注册进了 Prometheus，
        // /metrics 里永远是 0，看的人会以为批量落库从没发生过。
        if let Some(m) = &self.metrics {
            m.observe_batch_size(prepared.len());
        }
        let mut outcome = ArchiveOutcome::default();
        if prepared.is_empty() {
            return Ok(outcome);
        }
        let mut messages: Vec<crate::domain::aggregate::Message> =
            prepared.iter().map(|p| p.message.clone()).collect();
        let mut seen = std::collections::HashSet::new();
        messages.retain(|message| {
            seen.insert((
                message.extra.get("tenant_id").cloned(),
                message.server_id.clone(),
            ))
        });
        if let Some(repo) = &self.archive_repo {
            outcome = repo.archive_messages(ctx, &messages).await.map_err(|e| {
                map_infra_error(e, ErrorCode::DatabaseError, "Failed to store archive batch")
            })?;
            self.observe_ledger_outcome(&prepared, &outcome);
        }
        messages = self.durable_messages(&prepared, &outcome)?;
        if messages.is_empty() {
            return Ok(outcome);
        }
        self.register_plugin_entity_bindings(ctx, &messages).await;
        let repo = self.event_stream_repo.as_ref().ok_or_else(|| {
            flare_err!(
                ErrorCode::InternalError,
                "Event stream repository not configured"
            )
        })?;
        let events: Vec<Event> = messages
            .iter()
            .map(build_event_message)
            .collect::<Result<_>>()?;
        repo.append_events_to_stream(ctx, &events)
            .await
            .map_err(|e| {
                map_infra_error(
                    e,
                    ErrorCode::DatabaseError,
                    "Failed to append message events to durable event stream",
                )
            })?;
        if let Some(repo) = &self.hot_cache_repo
            && let Err(e) = repo.store_hot_batch(ctx, &messages).await
        {
            self.record_hot_cache_failure();
            warn!(
                error = ?e,
                batch_size = messages.len(),
                "Hot cache batch projection failed after durable message writes"
            );
        }
        Ok(outcome)
    }

    #[instrument(skip(self, ctx), fields(message_id = %message_id))]
    pub async fn cleanup_wal(&self, ctx: &Ctx, message_id: &str) -> Result<Option<bool>> {
        let Some(repo) = &self.wal_cleanup_repo else {
            return Ok(None);
        };

        if let Err(e) = repo.remove(ctx, message_id).await {
            warn!(error = ?e, message_id = %message_id, "WAL cleanup failed");
            return Ok(Some(false));
        }

        Ok(Some(true))
    }

    pub async fn publish_ack(&self, ctx: &Ctx, result: &PersistenceResult) -> Result<()> {
        let publisher = self
            .ack_publisher
            .as_ref()
            .ok_or_else(|| flare_err!(ErrorCode::InternalError, "ACK publisher not configured"))?;
        let persisted_ts = result.timeline.persisted_ts.unwrap_or_else(current_millis);
        let event = AckEvent {
            message_id: &result.message_id,
            conversation_id: &result.conversation_id,
            status: AckStatus::from_deduplicated(result.deduplicated),
            ingestion_ts: result.timeline.ingestion_ts,
            persisted_ts,
            deduplicated: result.deduplicated,
        };
        publisher
            .publish(ctx, event)
            .await
            .map_err(|e| map_infra_error(e, ErrorCode::InternalError, "Failed to publish ACK"))?;
        Ok(())
    }

    async fn publish_ack_and_record(
        &self,
        ctx: &Ctx,
        tenant_id: &str,
        result: &PersistenceResult,
    ) -> Result<()> {
        match self.publish_ack(ctx, result).await {
            Ok(()) => {
                self.record_write_stage_best_effort(
                    ctx,
                    tenant_id,
                    &result.message_id,
                    MessageWriteStage::AckPublished,
                );
                Ok(())
            }
            Err(err) => {
                let error = err.to_string();
                self.record_write_stage(
                    ctx,
                    tenant_id,
                    &result.message_id,
                    MessageWriteStage::AckPublishFailed,
                    Some(&error),
                )
                .await;
                Err(err)
            }
        }
    }

    /// 单条一致性流程：幂等 → 持久化 → ACK → WAL 清理
    pub async fn ensure_consistency(
        &self,
        ctx: &Ctx,
        prepared: PreparedMessage,
    ) -> Result<PersistenceResult> {
        let tenant_id = Self::ledger_tenant_id(&prepared)?;
        let message_id = prepared.message_id.clone();
        let conversation_id = prepared.conversation_id.clone();
        let timeline = prepared.timeline.clone();

        let outcome = self.persist_message(ctx, prepared).await?;
        let deduplicated = outcome.is_duplicate(&message_id) || outcome.was_archived(&message_id);

        let result = PersistenceResult {
            message_id,
            conversation_id,
            timeline,
            deduplicated,
        };
        self.publish_ack_and_record(ctx, &tenant_id, &result)
            .await?;

        match self.cleanup_wal(ctx, &result.message_id).await? {
            Some(true) => {
                self.record_write_stage_best_effort(
                    ctx,
                    &tenant_id,
                    &result.message_id,
                    MessageWriteStage::WalCleaned,
                );
            }
            Some(false) => {
                self.record_write_stage(
                    ctx,
                    &tenant_id,
                    &result.message_id,
                    MessageWriteStage::WalCleanupFailed,
                    Some("wal cleanup failed"),
                )
                .await;
            }
            None => {}
        }
        Ok(result)
    }

    /// 批量一致性流程：幂等 → 批量持久化 → ACK → WAL 清理
    pub async fn ensure_batch_consistency(
        &self,
        ctx: &Ctx,
        prepared: Vec<PreparedMessage>,
    ) -> Result<Vec<PersistenceResult>> {
        if prepared.is_empty() {
            return Ok(vec![]);
        }

        // PostgreSQL 的事务账本是唯一的完成依据；Redis 占位不参与成功判定。
        let messages: Vec<_> = prepared
            .into_iter()
            .map(|msg| Self::ledger_tenant_id(&msg).map(|tenant| (msg, tenant)))
            .collect::<Result<_>>()?;
        let outcome = self
            .persist_batch(ctx, messages.iter().map(|(msg, _)| msg.clone()).collect())
            .await?;
        let mut results = Vec::with_capacity(messages.len());
        for (msg, tenant_id) in &messages {
            let result = PersistenceResult {
                message_id: msg.message_id.clone(),
                conversation_id: msg.conversation_id.clone(),
                timeline: msg.timeline.clone(),
                deduplicated: outcome.is_duplicate(&msg.message_id)
                    || outcome.was_archived(&msg.message_id),
            };
            self.publish_ack_and_record(ctx, tenant_id, &result).await?;
            results.push(result);
        }
        for (msg, tenant_id) in &messages {
            match self.cleanup_wal(ctx, &msg.message_id).await? {
                Some(true) => {
                    self.record_write_stage_best_effort(
                        ctx,
                        tenant_id,
                        &msg.message_id,
                        MessageWriteStage::WalCleaned,
                    );
                }
                Some(false) => {
                    self.record_write_stage(
                        ctx,
                        tenant_id,
                        &msg.message_id,
                        MessageWriteStage::WalCleanupFailed,
                        Some("wal cleanup failed"),
                    )
                    .await;
                }
                None => {}
            }
        }
        Ok(results)
    }
}

/// 消息体 attributes 中声明租户的键：发送方可以提交它们，落库前一律改成命令租户。
const MESSAGE_TENANT_ATTRIBUTES: [&str; 2] = ["tenant_id", "x-tenant-id"];

/// 把消息体里的租户字段固定为落库租户（`prepare_message` 已从消息头取得）。归档行的
/// `extra`、事件流与写入台账都读 `extra["tenant_id"]`，这里保证它们与消息头一致。
fn pin_message_tenant(message: &mut crate::domain::aggregate::Message, tenant_id: &str) {
    for key in MESSAGE_TENANT_ATTRIBUTES {
        let declared = message.extra.get(key).map(String::as_str);
        if declared.is_some_and(|declared| normalize_tenant_id(declared) != tenant_id) {
            warn!(
                message_id = %message.server_id,
                attribute = key,
                tenant_id = %tenant_id,
                "Message attribute declares another tenant; storing under the envelope tenant"
            );
        }
        if key == "tenant_id" || declared.is_some() {
            message.extra.insert(key.to_string(), tenant_id.to_string());
        }
    }
}

/// `prepare_message` 固定下来的落库租户；缺失说明消息没有经过它，拒绝而不是写进租户 "0"。
fn prepared_tenant_id(message: &crate::domain::aggregate::Message) -> Result<String> {
    normalize_optional_tenant_id(message.extra.get("tenant_id").map(String::as_str)).ok_or_else(
        || {
            flare_err!(
                ErrorCode::InvalidParameter,
                "prepared message has no tenant"
            )
        },
    )
}

/// 从已持久化消息构建 EVENT_MESSAGE，供事件流写入（Sync 按 last_seq 拉取）
fn build_event_message(message: &crate::domain::aggregate::Message) -> Result<Event> {
    let tenant_id = prepared_tenant_id(message)?;
    let now = chrono::Utc::now();
    Ok(Event {
        tenant_id,
        conversation_id: message.conversation_id.clone(),
        seq: message.conversation_seq,
        r#type: EventType::Message,
        created_at_ms: Some(now.timestamp_millis()),
        operator_id: String::new(),
        event_seq: None,
        request_id: None,
        payload: Some(EventPayload::Message(Box::new(message.clone()))),
    })
}

#[cfg(test)]
#[path = "message_persistence_tests.rs"]
mod tests;
