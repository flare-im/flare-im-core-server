use std::collections::HashMap;
use std::sync::Arc;

use flare_im_core_service_kit::redis_connection::{RedisConnectionLimits, SharedRedisConnection};
use flare_im_server_runtime::error::Result;

use redis::{AsyncCommands, aio::ConnectionManager};
use serde_json::json;

use crate::domain::ports::presence::SignalPublisher;

const SIGNAL_CHANNEL_PREFIX: &str = "signal";

pub struct RedisSignalPublisher {
    /// 构造时定下的共享连接，第一次用时建立，之后各调用复用。
    redis: SharedRedisConnection,
}

impl RedisSignalPublisher {
    pub fn new(client: Arc<redis::Client>) -> Self {
        Self {
            redis: SharedRedisConnection::new(
                client.as_ref().clone(),
                RedisConnectionLimits::default(),
            ),
        }
    }

    fn signal_channel(&self, topic: &str) -> String {
        format!("{}:{}", SIGNAL_CHANNEL_PREFIX, topic)
    }

    async fn connection(&self) -> Result<ConnectionManager> {
        self.redis.get().await.map_err(|e| {
            flare_im_server_runtime::error::FlareError::system(format!(
                "failed to open redis connection: {}",
                e
            ))
        })
    }
}

impl SignalPublisher for RedisSignalPublisher {
    async fn publish_signal(
        &self,
        topic: &str,
        payload: &[u8],
        metadata: &HashMap<String, String>,
    ) -> Result<()> {
        let mut conn = self.connection().await?;
        let channel = self.signal_channel(topic);

        // 构建消息（使用 hex 编码二进制数据）
        use std::fmt::Write;
        let mut payload_hex = String::with_capacity(payload.len() * 2);
        for byte in payload {
            write!(&mut payload_hex, "{:02x}", byte).map_err(|e| {
                flare_im_server_runtime::error::FlareError::system(format!(
                    "Failed to encode payload hex: {}",
                    e
                ))
            })?;
        }

        let message = json!({
            "payload": payload_hex,
            "metadata": metadata,
            "timestamp": chrono::Utc::now().timestamp(),
        });

        // 发布到 Redis Pub/Sub
        let _: i64 = conn
            .publish(&channel, message.to_string())
            .await
            .map_err(|e| {
                flare_im_server_runtime::error::FlareError::system(format!(
                    "failed to publish signal: {}",
                    e
                ))
            })?;

        Ok(())
    }
}
