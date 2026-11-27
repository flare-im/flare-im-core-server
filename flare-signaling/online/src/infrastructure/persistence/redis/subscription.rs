use std::collections::HashMap;
use std::sync::Arc;

use flare_im_server_runtime::error::Result;

use redis::{AsyncCommands, aio::ConnectionManager};

use crate::bootstrap::config::OnlineConfig;

const SUBSCRIPTION_KEY_PREFIX: &str = "subscription";
const TOPIC_SUBSCRIBERS_KEY_PREFIX: &str = "topic:subscribers";

pub struct RedisSubscriptionRepository {
    client: Arc<redis::Client>,
    config: Arc<OnlineConfig>,
}

impl RedisSubscriptionRepository {
    pub fn new(client: Arc<redis::Client>, config: Arc<OnlineConfig>) -> Self {
        Self { client, config }
    }

    fn subscription_key(tenant_id: &str, user_id: &str) -> String {
        format!("{}:{}:{}", SUBSCRIPTION_KEY_PREFIX, tenant_id, user_id)
    }

    fn topic_subscribers_key(tenant_id: &str, topic: &str) -> String {
        format!("{}:{}:{}", TOPIC_SUBSCRIBERS_KEY_PREFIX, tenant_id, topic)
    }

    async fn connection(&self) -> Result<ConnectionManager> {
        ConnectionManager::new(self.client.as_ref().clone())
            .await
            .map_err(|e| {
                flare_im_server_runtime::error::FlareError::system(format!(
                    "failed to open redis connection: {}",
                    e
                ))
            })
    }
}

impl crate::domain::repository::SubscriptionRepository for RedisSubscriptionRepository {
    async fn add_subscription(
        &self,
        tenant_id: &str,
        user_id: String,
        topic: String,
    ) -> Result<()> {
        let mut conn = self.connection().await?;
        let user_key = Self::subscription_key(tenant_id, &user_id);
        let topic_key = Self::topic_subscribers_key(tenant_id, &topic);

        // 保存用户的订阅
        let _: () = conn.hset(&user_key, &topic, "1").await.map_err(|e| {
            flare_im_server_runtime::error::FlareError::system(format!(
                "failed to add subscription: {}",
                e
            ))
        })?;

        // 添加到主题的订阅者列表
        let _: () = conn.sadd(&topic_key, &user_id).await.map_err(|e| {
            flare_im_server_runtime::error::FlareError::system(format!("operation failed: {}", e))
        })?;

        // 设置过期时间
        let _: bool = conn
            .expire(&user_key, self.config.redis_ttl_seconds as i64)
            .await
            .map_err(|e| {
                flare_im_server_runtime::error::FlareError::system(format!(
                    "operation failed: {}",
                    e
                ))
            })?;

        Ok(())
    }

    async fn remove_subscription(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        topics: &[String],
    ) -> Result<()> {
        let user_id = ctx.user_id().ok_or_else(|| {
            flare_im_server_runtime::error::FlareError::system(
                "user_id is required in context".to_string(),
            )
        })?;
        let tenant_id = ctx.tenant_id().ok_or_else(|| {
            flare_im_server_runtime::error::FlareError::system(
                "tenant_id required for subscription",
            )
        })?;
        let mut conn = self.connection().await?;
        let user_key = Self::subscription_key(tenant_id, user_id);

        for topic in topics {
            // 从用户的订阅中移除
            let _: i64 = conn.hdel(&user_key, topic).await.map_err(|e| {
                flare_im_server_runtime::error::FlareError::system(format!(
                    "failed to remove subscription: {}",
                    e
                ))
            })?;

            // 从主题的订阅者列表中移除
            let topic_key = Self::topic_subscribers_key(tenant_id, topic);
            let _: i64 = conn.srem(&topic_key, user_id).await.map_err(|e| {
                flare_im_server_runtime::error::FlareError::system(format!(
                    "failed to remove subscriber: {}",
                    e
                ))
            })?;
        }

        Ok(())
    }

    async fn get_user_subscriptions(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
    ) -> Result<Vec<(String, HashMap<String, String>)>> {
        let user_id = ctx.user_id().ok_or_else(|| {
            flare_im_server_runtime::error::FlareError::system(
                "user_id is required in context".to_string(),
            )
        })?;
        let tenant_id = ctx.tenant_id().ok_or_else(|| {
            flare_im_server_runtime::error::FlareError::system(
                "tenant_id required for subscription",
            )
        })?;
        let mut conn = self.connection().await?;
        let user_key = Self::subscription_key(tenant_id, user_id);
        let subscriptions: HashMap<String, String> =
            conn.hgetall(&user_key).await.map_err(|e| {
                flare_im_server_runtime::error::FlareError::system(format!(
                    "failed to get subscriptions: {}",
                    e
                ))
            })?;

        let mut result = Vec::new();
        for (topic, value_str) in subscriptions {
            let value: serde_json::Value = serde_json::from_str(&value_str).map_err(|e| {
                flare_im_server_runtime::error::FlareError::system(format!(
                    "failed to parse subscription: {}",
                    e
                ))
            })?;

            let params: HashMap<String, String> = value
                .get("params")
                .and_then(|p| serde_json::from_value(p.clone()).ok())
                .unwrap_or_default();

            result.push((topic, params));
        }

        Ok(result)
    }

    async fn get_topic_subscribers(&self, tenant_id: &str, topic: &str) -> Result<Vec<String>> {
        let mut conn = self.connection().await?;
        let topic_key = Self::topic_subscribers_key(tenant_id, topic);
        let subscribers: Vec<String> = conn.smembers(&topic_key).await.map_err(|e| {
            flare_im_server_runtime::error::FlareError::system(format!("operation failed: {}", e))
        })?;

        Ok(subscribers)
    }
}
