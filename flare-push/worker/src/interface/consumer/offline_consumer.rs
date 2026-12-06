//! 离线推送消费者：解码离线通道上的 PushTask，交给离线推送用例，把结论映射成 ack / nack。
//! 过期、形状校验、投递时限、停泊与死信的决定都在 [`OfflinePushCommandHandler`] 里。

use std::sync::Arc;

use flare_im_core_contracts::event::decode_push_task;
use flare_im_server_runtime::mq::consumer::{
    ConsumerError, Message, MessageHandler, MessageResult,
};
use tracing::instrument;

use super::online_consumer::{dead_letter_error, message_result};
use crate::application::handlers::command::offline_push::OfflinePushCommandHandler;

/// 离线推送消费者处理器
pub struct OfflinePushHandler {
    handler: Arc<OfflinePushCommandHandler>,
}

#[async_trait::async_trait]
impl MessageHandler for OfflinePushHandler {
    #[instrument(skip(self), fields(
        topic = %message.context.topic,
        partition = message.context.partition,
        offset = message.context.offset,
    ))]
    async fn handle(&self, message: Message) -> Result<MessageResult, ConsumerError> {
        let task = decode_push_task(message.payload.as_slice())
            .map_err(|e| ConsumerError::Deserialization(format!("PushTask: {}", e)))?;
        self.handler
            .handle(&message.context.ctx, &task, &message.payload)
            .await
            .map(message_result)
            .map_err(dead_letter_error)
    }

    fn name(&self) -> &str {
        "push-offline-handler"
    }
}

/// 离线推送消费者工厂
pub struct OfflinePushConsumerFactory;

impl OfflinePushConsumerFactory {
    pub fn create_handler(handler: Arc<OfflinePushCommandHandler>) -> Arc<dyn MessageHandler> {
        Arc::new(OfflinePushHandler { handler })
    }
}
