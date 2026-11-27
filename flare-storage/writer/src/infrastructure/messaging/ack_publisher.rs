use std::sync::Arc;

use flare_im_core_contracts::Ctx;
use flare_im_server_runtime::error::Result;
use flare_im_server_runtime::mq::producer::Producer;
use serde_json::to_vec;
use tracing::instrument;

use crate::bootstrap::config::StorageWriterConfig;
use crate::domain::events::AckEvent;
use crate::domain::repository::AckPublisher;

pub struct MqAckPublisher {
    producer: Arc<dyn Producer>,
    subject: String,
}

impl MqAckPublisher {
    pub fn new(
        producer: Arc<dyn Producer>,
        _config: Arc<StorageWriterConfig>,
        subject: String,
    ) -> Self {
        Self { producer, subject }
    }
}

impl AckPublisher for MqAckPublisher {
    #[instrument(skip(self, event), fields(message_id = %event.message_id, conversation_id = %event.conversation_id))]
    async fn publish(&self, ctx: &Ctx, event: AckEvent<'_>) -> Result<()> {
        let payload = to_vec(&event)?;

        self.producer
            .send(
                ctx,
                &self.subject,
                Some(event.conversation_id),
                payload,
                Some(std::collections::HashMap::from([(
                    "x-message-id".to_string(),
                    event.message_id.to_string(),
                )])),
            )
            .await
            .map_err(|err| {
                flare_im_server_runtime::error::FlareError::system(format!(
                    "failed to publish ACK: {err}"
                ))
            })?;

        Ok(())
    }
}
