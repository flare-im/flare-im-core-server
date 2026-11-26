//! 会话 QPS 计数的 Redis 实现（INCR + 1 秒 EXPIRE 的固定窗口）。

use std::sync::Arc;

use async_trait::async_trait;
use flare_server_core::error::Result;
use redis::{AsyncCommands, aio::ConnectionManager};

use crate::domain::ports::SessionQpsCounterPort;

pub struct SessionQpsRedisAdapter {
    client: Arc<redis::Client>,
}

impl SessionQpsRedisAdapter {
    pub fn new(client: Arc<redis::Client>) -> Self {
        Self { client }
    }
}

#[async_trait]
impl SessionQpsCounterPort for SessionQpsRedisAdapter {
    async fn increment(&self, conversation_id: &str) -> Result<u32> {
        let mut conn = ConnectionManager::new(self.client.as_ref().clone()).await?;
        let key = format!("rate_limit:session_qps:{}", conversation_id);

        // 增加计数器并设置过期时间（1秒窗口）
        let count: u32 = conn.incr(&key, 1).await?;

        // 如果是第一次设置，则设置过期时间
        if count == 1 {
            let _: () = conn.expire(&key, 1).await?;
        }

        Ok(count)
    }
}
