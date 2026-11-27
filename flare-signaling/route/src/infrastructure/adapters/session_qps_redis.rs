//! 会话 QPS 计数的 Redis 实现（INCR + 1 秒 EXPIRE 的固定窗口）。

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use flare_im_server_runtime::error::{FlareError, Result};
use redis::{AsyncCommands, aio::ConnectionManager};
use tokio::sync::OnceCell;

use crate::domain::ports::SessionQpsCounterPort;

/// 一次计数（含首次建连）最多等多久：Redis 慢或不可达时不拖住消息路由。
const COUNT_TIMEOUT: Duration = Duration::from_millis(200);

pub struct SessionQpsRedisAdapter {
    client: Arc<redis::Client>,
    /// 连接复用（自动重连）；首次建连失败时下次再试。
    connection: OnceCell<ConnectionManager>,
}

impl SessionQpsRedisAdapter {
    pub fn new(client: Arc<redis::Client>) -> Self {
        Self {
            client,
            connection: OnceCell::new(),
        }
    }

    async fn count(&self, conversation_id: &str) -> Result<u32> {
        let mut conn = self
            .connection
            .get_or_try_init(|| self.client.get_connection_manager())
            .await?
            .clone();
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

#[async_trait]
impl SessionQpsCounterPort for SessionQpsRedisAdapter {
    async fn increment(&self, conversation_id: &str) -> Result<u32> {
        tokio::time::timeout(COUNT_TIMEOUT, self.count(conversation_id))
            .await
            .map_err(|_| FlareError::system("session QPS counter timed out"))?
    }
}
