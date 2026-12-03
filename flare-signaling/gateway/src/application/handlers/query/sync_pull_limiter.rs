//! Sync 拉取限流：app + user 双令牌桶。
//!
//! 应用阈值先取控制面投影的 `quota.core.sync_pull_qps`（调用方每次传入；`0` = 未投影 / 不限），
//! 再回落全局配置。投影配额是硬上限：速率与突发都取该值。两个作用域各自独立：
//! 某一作用域配置为 0 只关闭该作用域，不影响另一个。

use std::collections::HashMap;
use std::time::Instant;

use tokio::sync::Mutex;

/// `services.signaling_gateway.sync_pull`：app + user 双令牌桶（防登录风暴叠加大群 ping 拉取风暴）。
#[derive(Debug, Clone, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SyncPullRateLimitConfig {
    pub enabled: bool,
    pub user_requests_per_second: u32,
    pub user_burst: u32,
    pub app_requests_per_second: u32,
    pub app_burst: u32,
}

impl Default for SyncPullRateLimitConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            user_requests_per_second: 20,
            user_burst: 60,
            app_requests_per_second: 2_000,
            app_burst: 5_000,
        }
    }
}

pub struct SyncPullLimiter {
    config: SyncPullRateLimitConfig,
    state: Mutex<LimiterState>,
}

#[derive(Default)]
struct LimiterState {
    users: HashMap<String, Bucket>,
    apps: HashMap<String, Bucket>,
}

struct Bucket {
    tokens: f64,
    last_refill: Instant,
}

impl Bucket {
    fn new(burst: u32, now: Instant) -> Self {
        Self {
            tokens: burst as f64,
            last_refill: now,
        }
    }

    fn refill(&mut self, rate_per_second: u32, burst: u32, now: Instant) {
        if rate_per_second == 0 || burst == 0 {
            self.tokens = burst as f64;
            self.last_refill = now;
            return;
        }
        let elapsed = now.duration_since(self.last_refill).as_secs_f64();
        // `min(burst)` 也把配额收紧后的旧桶立刻夹到新上限。
        self.tokens = (self.tokens + elapsed * rate_per_second as f64).min(burst as f64);
        self.last_refill = now;
    }

    fn can_take(&self) -> bool {
        self.tokens >= 1.0
    }

    fn take(&mut self) {
        self.tokens -= 1.0;
    }
}

impl SyncPullLimiter {
    pub fn new(config: SyncPullRateLimitConfig) -> Self {
        Self {
            config,
            state: Mutex::new(LimiterState::default()),
        }
    }

    /// 应用作用域的有效 (rate, burst)：投影配额优先，`0` 回落全局。
    fn app_limits(&self, app_sync_pull_qps: u32) -> (u32, u32) {
        if app_sync_pull_qps > 0 {
            (app_sync_pull_qps, app_sync_pull_qps)
        } else {
            (self.config.app_requests_per_second, self.config.app_burst)
        }
    }

    /// `app_sync_pull_qps`：该应用投影里的 `quota.core.sync_pull_qps`；`0` = 用全局配置。
    pub async fn try_acquire(&self, app_id: &str, user_id: &str, app_sync_pull_qps: u32) -> bool {
        if !self.config.enabled {
            return true;
        }
        let (app_rate, app_burst) = self.app_limits(app_sync_pull_qps);
        let user_limited = self.config.user_requests_per_second > 0 && self.config.user_burst > 0;
        let app_limited = app_rate > 0 && app_burst > 0;
        if !user_limited && !app_limited {
            return true;
        }

        let now = Instant::now();
        let mut state = self.state.lock().await;

        let app_can_take = if app_limited {
            let app_bucket = state
                .apps
                .entry(app_id.to_string())
                .or_insert_with(|| Bucket::new(app_burst, now));
            app_bucket.refill(app_rate, app_burst, now);
            app_bucket.can_take()
        } else {
            true
        };

        let user_key = format!("{app_id}\x1f{user_id}");
        let user_can_take = if user_limited {
            let user_bucket = state
                .users
                .entry(user_key.clone())
                .or_insert_with(|| Bucket::new(self.config.user_burst, now));
            user_bucket.refill(
                self.config.user_requests_per_second,
                self.config.user_burst,
                now,
            );
            user_bucket.can_take()
        } else {
            true
        };

        if !app_can_take || !user_can_take {
            return false;
        }
        if app_limited && let Some(app_bucket) = state.apps.get_mut(app_id) {
            app_bucket.take();
        }
        if user_limited && let Some(user_bucket) = state.users.get_mut(&user_key) {
            user_bucket.take();
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn denies_after_user_burst_is_exhausted() {
        let limiter = SyncPullLimiter::new(SyncPullRateLimitConfig {
            enabled: true,
            user_requests_per_second: 1,
            user_burst: 2,
            app_requests_per_second: 100,
            app_burst: 100,
        });

        assert!(limiter.try_acquire("t1", "u1", 0).await);
        assert!(limiter.try_acquire("t1", "u1", 0).await);
        assert!(!limiter.try_acquire("t1", "u1", 0).await);
        assert!(limiter.try_acquire("t1", "u2", 0).await);
    }

    #[tokio::test]
    async fn denies_after_app_burst_is_exhausted() {
        let limiter = SyncPullLimiter::new(SyncPullRateLimitConfig {
            enabled: true,
            user_requests_per_second: 100,
            user_burst: 100,
            app_requests_per_second: 1,
            app_burst: 2,
        });

        assert!(limiter.try_acquire("t1", "u1", 0).await);
        assert!(limiter.try_acquire("t1", "u2", 0).await);
        assert!(!limiter.try_acquire("t1", "u3", 0).await);
    }

    #[tokio::test]
    async fn disabled_limiter_allows_requests() {
        let limiter = SyncPullLimiter::new(SyncPullRateLimitConfig {
            enabled: false,
            user_requests_per_second: 1,
            user_burst: 1,
            app_requests_per_second: 1,
            app_burst: 1,
        });

        assert!(limiter.try_acquire("t1", "u1", 0).await);
        assert!(limiter.try_acquire("t1", "u1", 0).await);
    }

    #[tokio::test]
    async fn app_quota_overrides_global_app_threshold() {
        let limiter = SyncPullLimiter::new(SyncPullRateLimitConfig {
            enabled: true,
            user_requests_per_second: 100,
            user_burst: 100,
            app_requests_per_second: 1_000,
            app_burst: 1_000,
        });

        // 投影配额 2/s → 突发 2，第三次拒绝；不同应用互不影响。
        assert!(limiter.try_acquire("t1", "u1", 2).await);
        assert!(limiter.try_acquire("t1", "u2", 2).await);
        assert!(!limiter.try_acquire("t1", "u3", 2).await);
        assert!(limiter.try_acquire("t2", "u1", 0).await);
    }

    #[tokio::test]
    async fn app_quota_applies_even_when_global_app_limit_is_off() {
        let limiter = SyncPullLimiter::new(SyncPullRateLimitConfig {
            enabled: true,
            user_requests_per_second: 100,
            user_burst: 100,
            app_requests_per_second: 0,
            app_burst: 0,
        });

        assert!(limiter.try_acquire("t1", "u1", 1).await);
        assert!(!limiter.try_acquire("t1", "u2", 1).await);
        // 无配额 + 全局关闭 = 应用维度不限。
        assert!(limiter.try_acquire("t2", "u1", 0).await);
        assert!(limiter.try_acquire("t2", "u2", 0).await);
    }

    #[tokio::test]
    async fn shrinking_quota_clamps_existing_bucket() {
        let limiter = SyncPullLimiter::new(SyncPullRateLimitConfig::default());
        assert!(limiter.try_acquire("t1", "u1", 100).await);
        // 配额从 100 收紧到 1：旧桶立刻夹到 1，且刚才已消费 → 需要等补充。
        assert!(limiter.try_acquire("t1", "u2", 1).await);
        assert!(!limiter.try_acquire("t1", "u3", 1).await);
    }
}
