use std::sync::Arc;

use flare_im_server_runtime::error::ErrorCode;
use flare_im_server_runtime::error::Result;
use futures_util::StreamExt;
use tokio::sync::mpsc;

use crate::domain::aggregate::OnlineStatusRecord;
use crate::domain::ports::presence::{PresenceChangeEvent, PresenceWatcher};

const PRESENCE_CHANNEL_PREFIX: &str = "presence";

/// Redis 实现的在线状态监听器。
pub struct RedisPresenceWatcher {
    client: Arc<redis::Client>,
}

impl RedisPresenceWatcher {
    pub fn new(client: Arc<redis::Client>) -> Self {
        Self { client }
    }

    fn presence_channel(tenant_id: &str, user_id: &str) -> String {
        format!("{}:{}:{}", PRESENCE_CHANNEL_PREFIX, tenant_id, user_id)
    }

    fn parse_presence_event(user_id: &str, payload: &str) -> Result<PresenceChangeEvent> {
        use serde_json::Value;

        let json: Value = serde_json::from_str(payload).map_err(|e| {
            flare_im_server_runtime::flare_err!(
                ErrorCode::InternalError,
                format!("Failed to parse presence event: {}", e)
            )
        })?;

        let status = OnlineStatusRecord {
            online: json
                .get("online")
                .and_then(|v| v.as_bool())
                .ok_or_else(|| {
                    flare_im_server_runtime::flare_err!(
                        ErrorCode::InternalError,
                        "presence event missing online"
                    )
                })?,
            server_id: json
                .get("server_id")
                .and_then(|v: &Value| v.as_str())
                .map(|s: &str| s.to_string())
                .unwrap_or_default(),
            gateway_id: json
                .get("gateway_id")
                .and_then(|v: &Value| v.as_str())
                .map(|s: &str| s.to_string()),
            cluster_id: json
                .get("cluster_id")
                .and_then(|v: &Value| v.as_str())
                .map(|s: &str| s.to_string()),
            last_seen: json
                .get("last_seen")
                .and_then(|v: &Value| v.as_i64())
                .and_then(|ts: i64| chrono::DateTime::from_timestamp(ts, 0)),
            device_id: json
                .get("device_id")
                .and_then(|v: &Value| v.as_str())
                .map(|s: &str| s.to_string()),
            device_platform: json
                .get("device_platform")
                .and_then(|v: &Value| v.as_str())
                .map(|s: &str| s.to_string()),
        };

        Ok(PresenceChangeEvent {
            user_id: user_id.to_string(),
            status,
            occurred_at: json
                .get("occurred_at")
                .and_then(|v: &Value| v.as_i64())
                .and_then(|ts: i64| chrono::DateTime::from_timestamp(ts, 0))
                .ok_or_else(|| {
                    flare_im_server_runtime::flare_err!(
                        ErrorCode::InternalError,
                        "presence event missing occurred_at"
                    )
                })?,
            conflict_action: json.get("conflict_action").and_then(|v: &Value| {
                v.as_i64().and_then(|i: i64| {
                    if i >= i32::MIN as i64 && i <= i32::MAX as i64 {
                        Some(i as i32)
                    } else {
                        None
                    }
                })
            }),
            reason: json
                .get("reason")
                .and_then(|v: &Value| v.as_str())
                .map(|s: &str| s.to_string()),
        })
    }
}

impl PresenceWatcher for RedisPresenceWatcher {
    async fn watch_presence(
        &self,
        tenant_id: &str,
        user_ids: &[String],
    ) -> Result<mpsc::Receiver<Result<PresenceChangeEvent>>> {
        let (tx, rx) = mpsc::channel(100);
        let channel_prefix = format!("{PRESENCE_CHANNEL_PREFIX}:{tenant_id}:");
        let channels: Vec<String> = user_ids
            .iter()
            .map(|id| id.trim())
            .filter(|id| !id.is_empty())
            .map(|id| Self::presence_channel(tenant_id, id))
            .collect();

        if channels.is_empty() {
            return Ok(rx);
        }
        let redis_error = |error: redis::RedisError| {
            flare_im_server_runtime::error::FlareError::system(format!("redis presence: {error}"))
        };
        let mut pubsub = self.client.get_async_pubsub().await.map_err(redis_error)?;
        pubsub.subscribe(channels).await.map_err(redis_error)?;

        tokio::spawn(async move {
            let mut messages = pubsub.on_message();
            loop {
                let msg = tokio::select! {
                    biased;
                    _ = tx.closed() => break,
                    msg = messages.next() => msg,
                };
                let Some(msg) = msg else { break };
                let channel = msg.get_channel_name().to_string();
                let Some(user_id) = channel.strip_prefix(&channel_prefix) else {
                    continue;
                };
                let payload = match msg.get_payload::<String>() {
                    Ok(payload) => payload,
                    Err(err) => {
                        let _ = tx
                            .send(Err(flare_im_server_runtime::error::FlareError::system(
                                format!("redis pubsub payload: {err}"),
                            )))
                            .await;
                        continue;
                    }
                };
                let event = Self::parse_presence_event(user_id, &payload);
                if tx.send(event).await.is_err() {
                    break;
                }
            }
        });

        Ok(rx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    #[ignore = "requires an isolated Redis at FLARE_PRESENCE_TEST_REDIS_URL"]
    async fn presence_subscription_is_ready_and_detaches_even_while_idle() {
        let url = std::env::var("FLARE_PRESENCE_TEST_REDIS_URL").unwrap();
        let client = Arc::new(redis::Client::open(url).unwrap());
        let watcher = RedisPresenceWatcher::new(client.clone());
        let mut events = watcher
            .watch_presence("app-a", &["peer".into()])
            .await
            .unwrap();
        let mut connection = client.get_multiplexed_async_connection().await.unwrap();
        let payload = r#"{"online":true,"occurred_at":42}"#;
        let other_app: u64 = redis::cmd("PUBLISH")
            .arg("presence:app-b:peer")
            .arg(payload)
            .query_async(&mut connection)
            .await
            .unwrap();
        let deliveries: u64 = redis::cmd("PUBLISH")
            .arg("presence:app-a:peer")
            .arg(payload)
            .query_async(&mut connection)
            .await
            .unwrap();
        assert_eq!(other_app, 0);
        assert_eq!(deliveries, 1);
        let seen = tokio::time::timeout(Duration::from_secs(1), events.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert_eq!(seen.user_id, "peer");
        assert!(seen.status.online);

        drop(events);
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                let (_, subscribers): (String, u64) = redis::cmd("PUBSUB")
                    .arg("NUMSUB")
                    .arg("presence:app-a:peer")
                    .query_async(&mut connection)
                    .await
                    .unwrap();
                if subscribers == 0 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("idle subscription should close without another publish");
    }
}
