//! 存储消费者处理器 - 处理 TOPIC_MESSAGE_MAIN 中的消息
//!
//! ## 核心职责
//! 1. 消费 TOPIC_MESSAGE_MAIN 中的 MqEnvelope 消息
//! 2. 消费者组由 [crate::bootstrap::config::MessageOrchestratorConfig] 的 `JetStreamConsumerConfig::consumer_group`（默认 `ORCHESTRATOR_MAIN_GROUP_DEFAULT`）与 [ConsumerConfig::jetstream_consumer_group_override] 决定
//! 3. 反序列化 MqEnvelope、解出 [`MainStreamEntry`] 并调用 StorageHandler 处理
//!
//! ## 设计原则
//! - Interface 层：负责 MQ 消息的接收和反序列化
//! - 上下文重建：从 MQ headers 中提取追踪信息
//! - 委托给 Application 层：调用 StorageHandler 处理业务

use std::sync::Arc;

use flare_im_core_contracts::tenant::normalize_optional_tenant_id;
use flare_im_core_contracts::{Ctx, context_from_mq_metadata};
use flare_im_server_runtime::mq::consumer::{
    ConsumerError, Message, MessageHandler, MessageResult,
};
use flare_proto::common::{MqEnvelope, MqPayloadKind, mq_envelope};
use tracing::instrument;

use crate::application::commands::MainStreamEntry;
use crate::application::handlers::command::StorageHandler;
use crate::application::handlers::command::ingestion_ts_from_headers;

/// 解出主流信封里的一条记录。载荷类型不认识返回 `Ok(None)`（跳过），声明的载荷缺失是错误。
fn main_stream_entry(envelope: MqEnvelope) -> Result<Option<MainStreamEntry>, String> {
    let kind = envelope.payload_kind;
    if kind == MqPayloadKind::Message as i32 {
        let Some(mq_envelope::Payload::Message(message)) = envelope.payload else {
            return Err("Message payload is missing in MqEnvelope".to_string());
        };
        return Ok(Some(MainStreamEntry::Message {
            message,
            ingestion_ts_ms: ingestion_ts_from_headers(&envelope.headers),
            recipient_user_ids: envelope.recipient_user_ids,
            large_conversation: envelope.large_conversation,
        }));
    }
    if kind == MqPayloadKind::Event as i32 {
        let Some(mq_envelope::Payload::Event(event)) = envelope.payload else {
            return Err("Event payload is missing in MqEnvelope".to_string());
        };
        return Ok(Some(MainStreamEntry::Event {
            event,
            recipient_user_ids: envelope.recipient_user_ids,
        }));
    }
    Ok(None)
}

/// 主队列信封的消息头里没有租户：不扇出，首投即进死信（不再按租户 "0" 继续）。
const ENVELOPE_WITHOUT_TENANT: &str = "main queue envelope without a tenant header";

/// 从外层 MQ headers + 内层 MqEnvelope headers 重建上下文。租户只认生产方（ingest）按已验证
/// 上下文写的 `x-tenant-id`；缺失时返回不可重试的 [`ConsumerError::DeadLetter`]。
fn envelope_context(message: &Message, envelope: &MqEnvelope) -> Result<Ctx, ConsumerError> {
    let mut merged_headers = message.context.headers.clone();
    for (key, value) in &envelope.headers {
        merged_headers.insert(key.clone(), value.clone());
    }
    let ctx = context_from_mq_metadata(&merged_headers);
    if normalize_optional_tenant_id(ctx.tenant_id()).is_none() {
        tracing::error!(
            envelope_id = %envelope.envelope_id,
            conversation_id = %envelope.conversation_id,
            reason = ENVELOPE_WITHOUT_TENANT,
            "Rejecting main queue envelope without a tenant header"
        );
        return Err(ConsumerError::DeadLetter(
            ENVELOPE_WITHOUT_TENANT.to_string(),
        ));
    }
    Ok(ctx)
}

/// 存储消费者处理器
///
/// 处理 `TOPIC_MESSAGE_MAIN` 中的消息；JetStream `group.id` 见编排器 `JetStreamConsumerConfig` 与 `wire::initialize` 中的 `ConsumerConfig`。
pub struct StorageConsumerHandler {
    /// 存储处理器（编排层）
    storage_handler: Arc<StorageHandler>,
}

impl StorageConsumerHandler {
    /// 创建新的存储消费者处理器
    pub fn new(storage_handler: Arc<StorageHandler>) -> Self {
        Self { storage_handler }
    }
}

#[async_trait::async_trait]
impl MessageHandler for StorageConsumerHandler {
    /// 处理 MQ 消息
    ///
    /// # 处理流程
    /// 1. 反序列化 MqEnvelope
    /// 2. 从 headers 中重建上下文
    /// 3. 调用 StorageHandler.handle_entry()
    /// 4. 返回处理结果
    ///
    /// # 参数
    /// - `message`: MQ 消息
    ///
    /// # 返回
    /// - `Ok(MessageResult::Ack)`: 处理成功
    /// - `Err(ConsumerError)`: 处理失败
    #[instrument(skip(self), fields(
        topic = %message.context.topic,
        partition = message.context.partition,
        offset = message.context.offset,
    ))]
    async fn handle(&self, message: Message) -> Result<MessageResult, ConsumerError> {
        // 1. 反序列化 MqEnvelope（直接解码，不需要 content-type 校验）
        let envelope = message.decode_protobuf::<MqEnvelope>().map_err(|e| {
            tracing::error!(
                error = %e,
                topic = %message.context.topic,
                "Failed to deserialize MqEnvelope"
            );
            ConsumerError::Deserialization(format!("Failed to deserialize MqEnvelope: {}", e))
        })?;

        tracing::trace!(
            envelope_id = %envelope.envelope_id,
            conversation_id = %envelope.conversation_id,
            payload_kind = ?envelope.payload_kind,
            seq = envelope.seq,
            "Processing MqEnvelope from TOPIC_MESSAGE_MAIN"
        );

        // 2. 从外层 MQ headers + 内层 MqEnvelope headers 中重建上下文；没有租户首投即进死信。
        let ctx = envelope_context(&message, &envelope)?;

        // 3. 解出记录交给 StorageHandler；载荷类型不认识的跳过
        let envelope_id = envelope.envelope_id.clone();
        let entry = match main_stream_entry(envelope) {
            Ok(Some(entry)) => entry,
            Ok(None) => {
                tracing::warn!(
                    envelope_id = %envelope_id,
                    "Unknown payload kind in MqEnvelope, skipping"
                );
                return Ok(MessageResult::Ack);
            }
            Err(error) => {
                return Err(ConsumerError::Handler(format!(
                    "StorageHandler error: {error}"
                )));
            }
        };
        match self.storage_handler.handle_entry(&ctx, entry).await {
            Ok(()) => {
                tracing::trace!(
                    topic = %message.context.topic,
                    partition = message.context.partition,
                    offset = message.context.offset,
                    elapsed_ms = message.context.elapsed_ms(),
                    "Successfully processed MqEnvelope"
                );
                Ok(MessageResult::Ack)
            }
            Err(e) => {
                tracing::error!(
                    error = %e,
                    topic = %message.context.topic,
                    partition = message.context.partition,
                    offset = message.context.offset,
                    "Failed to process MqEnvelope"
                );
                // 根据错误类型决定是否重试
                Err(ConsumerError::Handler(format!(
                    "StorageHandler error: {}",
                    e
                )))
            }
        }
    }

    /// 获取处理器名称
    fn name(&self) -> &str {
        "storage-consumer-handler"
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flare_im_core_contracts::context_to_mq_metadata;
    use flare_im_server_runtime::Context;
    use flare_im_server_runtime::mq::consumer::{ContentType, MessageContext};

    fn main_queue_message(header_tenant: Option<&str>) -> (Message, MqEnvelope) {
        let mut sender = Context::with_request_id("req-main");
        if let Some(tenant_id) = header_tenant {
            sender = sender.with_tenant_id(tenant_id);
        }
        let headers = context_to_mq_metadata(&std::sync::Arc::new(sender));
        let envelope = MqEnvelope {
            envelope_id: "env-1".to_string(),
            conversation_id: "conv-1".to_string(),
            headers: headers.clone(),
            ..MqEnvelope::default()
        };
        let mut context = MessageContext::new(
            std::sync::Arc::new(Context::with_request_id("transport")),
            "flare.im.message.main".to_string(),
        );
        context.headers = headers;
        (
            Message::new(Vec::new(), ContentType::Protobuf, context),
            envelope,
        )
    }

    /// 主队列信封缺租户时直接进死信，不再以租户 "0" 继续扇出到存储与推送（W11-T）。
    #[test]
    fn envelope_without_tenant_is_dead_lettered() {
        let (message, envelope) = main_queue_message(None);
        let error = envelope_context(&message, &envelope).expect_err("no tenant");
        assert!(matches!(error, ConsumerError::DeadLetter(_)), "{error:?}");
        assert!(!error.is_retryable());

        for tenant in ["tenant-a", "0"] {
            let (message, envelope) = main_queue_message(Some(tenant));
            let ctx = envelope_context(&message, &envelope).expect("tenant header");
            assert_eq!(ctx.tenant_id(), Some(tenant));
        }
    }
}
