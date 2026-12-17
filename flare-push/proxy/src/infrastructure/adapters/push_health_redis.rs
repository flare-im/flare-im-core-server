//! 推送投递健康的读取与测试推送的限频，都在推送 Redis（与决策链、设备绑定同一个实例）。
//!
//! - 健康桶由 push-worker 按 `flare_im_core_contracts::push_health` 的格式累加，这里只读：
//!   一条流水线 `HGETALL` 各厂商各小时的桶。
//! - 限频：`push:test:rate:{app}:{分钟}` 计数，`INCR` 与 `EXPIRE 120` 在一个事务里，超过每分钟上限就拒绝。

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use flare_im_core_contracts::push_health::{HealthBucket, health_key};
use flare_im_core_service_kit::redis_connection::SharedRedisConnection;

use crate::domain::aggregate::push_trace::TraceReadUnavailable;
use crate::domain::aggregate::test_push::{TestPushError, rate_decision};

/// 一次读或限频（含建连）的时限。员工在等，慢了就报不可用。
const BUDGET: Duration = Duration::from_secs(3);

/// 限频计数留多久：本分钟用完就没用了，多留一分钟容忍时钟边界。
const RATE_WINDOW_TTL_SECS: u64 = 120;

/// 本分钟的限频计数键。
fn rate_key(app_id: &str, now_ms: i64) -> String {
    format!("push:test:rate:{app_id}:{}", now_ms.div_euclid(60_000))
}

pub struct PushHealthStore {
    redis: Arc<SharedRedisConnection>,
}

impl PushHealthStore {
    pub fn new(redis: Arc<SharedRedisConnection>) -> Self {
        Self { redis }
    }
}

#[async_trait::async_trait]
impl crate::domain::ports::PushHealthReader for PushHealthStore {
    async fn buckets(
        &self,
        app_id: &str,
        providers: &[&str],
        hours: &[String],
    ) -> Result<Vec<Vec<HealthBucket>>, TraceReadUnavailable> {
        if providers.is_empty() || hours.is_empty() {
            return Ok(vec![Vec::new(); providers.len()]);
        }
        let mut pipeline = redis::pipe();
        for provider in providers {
            for hour in hours {
                pipeline
                    .cmd("HGETALL")
                    .arg(health_key(app_id, provider, hour));
            }
        }
        let rows: Vec<HashMap<String, String>> = tokio::time::timeout(BUDGET, async {
            let mut connection = self.redis.get().await?;
            pipeline.query_async(&mut connection).await
        })
        .await
        .map_err(|_| TraceReadUnavailable)?
        .map_err(|_| TraceReadUnavailable)?;
        Ok(rows
            .chunks(hours.len())
            .map(|chunk| chunk.iter().map(HealthBucket::from_fields).collect())
            .collect())
    }
}

/// 测试推送的按应用限频。
pub struct TestPushRateRedis {
    redis: Arc<SharedRedisConnection>,
}

impl TestPushRateRedis {
    pub fn new(redis: Arc<SharedRedisConnection>) -> Self {
        Self { redis }
    }
}

#[async_trait::async_trait]
impl crate::domain::ports::TestPushRateLimiter for TestPushRateRedis {
    async fn admit(&self, app_id: &str) -> Result<(), TestPushError> {
        let key = rate_key(app_id, chrono::Utc::now().timestamp_millis());
        let count: u64 = tokio::time::timeout(BUDGET, async {
            let mut connection = self.redis.get().await?;
            let (count,): (u64,) = redis::pipe()
                .atomic()
                .cmd("INCR")
                .arg(&key)
                .cmd("EXPIRE")
                .arg(&key)
                .arg(RATE_WINDOW_TTL_SECS)
                .ignore()
                .query_async(&mut connection)
                .await?;
            Ok::<_, redis::RedisError>(count)
        })
        .await
        .map_err(|_| TestPushError::Unavailable)?
        .map_err(|_| TestPushError::Unavailable)?;
        rate_decision(count)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_rate_key_is_per_app_and_minute() {
        assert_eq!(rate_key("app-1", 0), "push:test:rate:app-1:0");
        assert_eq!(rate_key("app-1", 59_999), "push:test:rate:app-1:0");
        assert_eq!(rate_key("app-1", 60_000), "push:test:rate:app-1:1");
        assert_ne!(rate_key("app-1", 1), rate_key("app-2", 1));
    }
}
