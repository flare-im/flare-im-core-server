//! 网关进程的请求令牌桶：每秒补 `per_second` 个令牌，最多存 `burst` 个（至少 1 个）。

use std::sync::{Arc, Mutex, PoisonError};
use std::time::Instant;

use flare_im_core_service_kit::gateway::RateLimitConfig;

#[derive(Clone)]
pub struct RequestRateLimiter(Arc<Mutex<TokenBucket>>);

struct TokenBucket {
    per_second: f64,
    capacity: f64,
    tokens: f64,
    refilled_at: Instant,
}

impl RequestRateLimiter {
    /// 关闭时为 `None`，网关不挂限流层。配置校验已保证开启时速率大于 0。
    pub fn from_config(config: &RateLimitConfig) -> Option<Self> {
        if !config.enabled {
            return None;
        }
        Some(Self::new(
            config.requests_per_second,
            config.burst_capacity,
            Instant::now(),
        ))
    }

    pub(crate) fn new(per_second: u32, burst: u32, now: Instant) -> Self {
        let capacity = f64::from(burst.max(1));
        Self(Arc::new(Mutex::new(TokenBucket {
            per_second: f64::from(per_second),
            capacity,
            tokens: capacity,
            refilled_at: now,
        })))
    }

    /// 按 `now` 补令牌后取一个；取不到为 `false`。
    pub(crate) fn try_acquire(&self, now: Instant) -> bool {
        let mut bucket = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let elapsed = now.saturating_duration_since(bucket.refilled_at);
        bucket.tokens =
            (bucket.tokens + elapsed.as_secs_f64() * bucket.per_second).min(bucket.capacity);
        bucket.refilled_at = bucket.refilled_at.max(now);
        if bucket.tokens >= 1.0 {
            bucket.tokens -= 1.0;
            true
        } else {
            false
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn the_bucket_allows_a_burst_then_refills_at_the_configured_rate() {
        let start = Instant::now();
        let limiter = RequestRateLimiter::new(2, 3, start);
        assert!((0..3).all(|_| limiter.try_acquire(start)));
        assert!(!limiter.try_acquire(start));
        // 半秒补 1 个，再取就空了。
        let later = start + Duration::from_millis(500);
        assert!(limiter.try_acquire(later));
        assert!(!limiter.try_acquire(later));
        // 空闲很久也只存到突发容量。
        let idle = later + Duration::from_secs(60);
        assert!((0..3).all(|_| limiter.try_acquire(idle)));
        assert!(!limiter.try_acquire(idle));
    }

    #[test]
    fn a_disabled_limit_installs_nothing_and_a_zero_burst_still_admits_one() {
        let mut config = RateLimitConfig {
            enabled: false,
            requests_per_second: 1,
            burst_capacity: 0,
        };
        assert!(RequestRateLimiter::from_config(&config).is_none());
        config.enabled = true;
        let limiter = RequestRateLimiter::from_config(&config).unwrap();
        let now = Instant::now();
        assert!(limiter.try_acquire(now));
        assert!(!limiter.try_acquire(now));
    }
}
