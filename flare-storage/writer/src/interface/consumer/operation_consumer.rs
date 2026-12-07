//! 操作事件消费者 - 处理 TOPIC_MESSAGE_EVENTS 中的 MqEnvelope 消息
//!
//! ## 核心职责
//! 1. 消费 TOPIC_MESSAGE_EVENTS 中的 MqEnvelope 消息
//! 2. 反序列化 MqEnvelope 并验证 payload_kind 为 EVENT
//! 3. 调用 MessageOperationCommandHandler 处理操作事件
//!
//! ## 设计原则
//! - Interface 层：负责 MQ 消息的接收和反序列化
//! - 上下文重建：从 MQ headers 中提取追踪信息
//! - 委托给 Application 层：调用 MessageOperationCommandHandler 处理业务

use std::sync::Arc;

use async_trait::async_trait;
use flare_im_core_contracts::context_from_mq_metadata;
use flare_im_core_protocol_grpc_types::common::{MqEnvelope, MqPayloadKind, mq_envelope};
use flare_im_server_runtime::error::FlareError;
use flare_im_server_runtime::mq::consumer::{
    ConsumerError, Message, MessageHandler, MessageResult,
};
use tracing::instrument;

use crate::application::commands::ProcessEventCommand;
use crate::application::handlers::MessageOperationCommandHandler;
use crate::application::handlers::command::operation::is_operation_conflict;
use crate::domain::{ArchiveStoreRepository, EventStreamRepository};
use crate::interface::consumer::convert::{enrich_operation_event_from_ctx, event_from_proto};

/// 操作事件消费者处理器
///
/// 处理 `TOPIC_MESSAGE_EVENTS` 中的 MqEnvelope 消息，负责操作事件持久化；具体仓储由 bootstrap 选定。
pub struct MessageEventsHandler<A, E>
where
    A: ArchiveStoreRepository + Send + Sync,
    E: EventStreamRepository + Send + Sync,
{
    /// 操作事件处理器（应用层）
    operation_handler: Arc<MessageOperationCommandHandler<A, E>>,
}

impl<A, E> MessageEventsHandler<A, E>
where
    A: ArchiveStoreRepository + Send + Sync,
    E: EventStreamRepository + Send + Sync,
{
    /// 创建新的操作事件消费者处理器
    ///
    /// # 参数
    /// - `operation_handler`: 消息操作处理器
    ///
    /// # 返回
    /// - `Self`: 操作事件消费者处理器实例
    pub fn new(operation_handler: Arc<MessageOperationCommandHandler<A, E>>) -> Self {
        Self { operation_handler }
    }
}

#[async_trait]
impl<A, E> MessageHandler for MessageEventsHandler<A, E>
where
    A: ArchiveStoreRepository + Send + Sync + 'static,
    E: EventStreamRepository + Send + Sync + 'static,
{
    /// 处理 MQ 消息
    ///
    /// # 处理流程
    /// 1. 反序列化 MqEnvelope
    /// 2. 验证 payload_kind 为 EVENT
    /// 3. 从 payload 提取 Event
    /// 4. 从 headers 中重建上下文
    /// 5. 调用 MessageOperationCommandHandler.handle()
    /// 6. 返回处理结果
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
        // 1. 反序列化 MqEnvelope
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
            "Processing MqEnvelope from TOPIC_MESSAGE_EVENTS"
        );

        // 2. 验证 payload_kind
        if envelope.payload_kind != MqPayloadKind::Event as i32 {
            tracing::warn!(
                envelope_id = %envelope.envelope_id,
                payload_kind = ?envelope.payload_kind,
                "Unexpected payload_kind, expected EVENT, skipping"
            );
            return Ok(MessageResult::Ack);
        }

        // 3. 从 payload oneof 提取 Event
        let proto_event = match &envelope.payload {
            Some(mq_envelope::Payload::Event(e)) => e,
            _ => {
                tracing::error!(
                    envelope_id = %envelope.envelope_id,
                    "Event payload is missing or not Event variant"
                );
                return Err(ConsumerError::Deserialization(
                    "Event payload is missing or not Event variant".to_string(),
                ));
            }
        };

        // 4. 从外层 MQ headers + 内层 MqEnvelope headers 中重建上下文。
        let mut merged_headers = message.context.headers.clone();
        for (key, value) in &envelope.headers {
            merged_headers.insert(key.clone(), value.clone());
        }
        let ctx = context_from_mq_metadata(&merged_headers);

        // 5. 转换为领域事件并补全上下文：应用只取消息头，取不到首投即进死信，不按应用 "0" 写。
        let mut event = event_from_proto(proto_event);
        if let Err(reason) = enrich_operation_event_from_ctx(&mut event, &ctx) {
            tracing::error!(
                envelope_id = %envelope.envelope_id,
                conversation_id = %envelope.conversation_id,
                reason,
                "Rejecting operation event without an app header"
            );
            return Err(ConsumerError::DeadLetter(reason.to_string()));
        }

        // 6. 调用 Application 层
        match self
            .operation_handler
            .handle(&ctx, ProcessEventCommand { event })
            .await
        {
            Ok(result) => {
                tracing::trace!(
                    topic = %message.context.topic,
                    partition = message.context.partition,
                    offset = message.context.offset,
                    message_id = %result.message_id,
                    conversation_id = %result.conversation_id,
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
                Err(operation_failure(e))
            }
        }
    }

    /// 获取处理器名称
    fn name(&self) -> &str {
        "storage-message-events-handler"
    }
}

/// 处理失败的去向：与同一 seq 上另一个事件的冲突重投也不会变，直接进死信；其余按可重试失败交给重投。
fn operation_failure(error: FlareError) -> ConsumerError {
    if is_operation_conflict(&error) {
        ConsumerError::DeadLetter(format!("operation event conflict: {error}"))
    } else {
        ConsumerError::Handler(format!("MessageOperationCommandHandler error: {error}"))
    }
}

/// 操作事件消费者工厂
///
/// 提供创建操作事件处理器的便捷方法
pub struct MessageEventsConsumerFactory;

impl MessageEventsConsumerFactory {
    /// 创建操作事件处理器
    ///
    /// # 参数
    /// - `operation_handler`: 消息操作处理器
    ///
    /// # 返回
    /// - `Arc<dyn MessageHandler>`: 操作事件处理器实例
    pub fn create_handler<A, E>(
        operation_handler: Arc<MessageOperationCommandHandler<A, E>>,
    ) -> Arc<dyn MessageHandler>
    where
        A: ArchiveStoreRepository + Send + Sync + 'static,
        E: EventStreamRepository + Send + Sync + 'static,
    {
        Arc::new(MessageEventsHandler::new(operation_handler))
    }

    /// 获取订阅的主题
    ///
    /// # 返回
    /// - `&'static str`: 主题名称
    pub fn topic() -> &'static str {
        flare_im_core_contracts::constants::topics::TOPIC_MESSAGE_EVENTS
    }

    /// 获取消费者组名称
    ///
    /// # 返回
    /// - `&'static str`: 消费者组名称
    pub fn consumer_group() -> &'static str {
        flare_im_core_contracts::constants::groups::STORAGE_GROUP_DEFAULT
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flare_im_server_runtime::error::ErrorCode;
    use flare_im_server_runtime::flare_err;

    /// 冲突直接进死信（W13-R1）；其余失败仍走重投。
    #[test]
    fn conflicts_go_straight_to_the_dead_letter_queue_and_other_failures_are_retried() {
        let conflict = operation_failure(flare_err!(
            ErrorCode::HttpConflict,
            "operation event conflict app_id=t conversation_id=c seq=1 existing_type=8"
        ));
        assert!(
            matches!(conflict, ConsumerError::DeadLetter(_)),
            "{conflict}"
        );
        assert!(conflict.should_dead_letter());

        let database = operation_failure(flare_err!(ErrorCode::DatabaseError, "pool timed out"));
        assert!(matches!(database, ConsumerError::Handler(_)), "{database}");
        assert!(database.is_retryable());
    }
}
