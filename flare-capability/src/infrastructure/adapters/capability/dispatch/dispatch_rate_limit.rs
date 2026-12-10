//! Fixed-window admission by application, user and plugin.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Duration;

use tokio::time::Instant;

use crate::domain::ports::capability::DispatchAdmission;

const WINDOW: Duration = Duration::from_secs(60);
const MAX_ACTIVE_KEYS: usize = 100_000;

#[derive(Default)]
struct Window {
    bucket: u64,
    counts: HashMap<(String, String, String), u32>,
}

pub struct DispatchRateLimiter {
    max: u32,
    started: Instant,
    window: Mutex<Window>,
}

impl DispatchRateLimiter {
    pub fn new(max_per_minute: u32) -> Self {
        Self {
            max: max_per_minute,
            started: Instant::now(),
            window: Mutex::new(Window::default()),
        }
    }
}

impl DispatchAdmission for DispatchRateLimiter {
    fn admit(&self, app_id: &str, user_id: &str, plugin_id: &str) -> bool {
        let bucket = self.started.elapsed().as_secs() / WINDOW.as_secs();
        let Ok(mut state) = self.window.lock() else {
            return false;
        };
        if bucket > state.bucket {
            state.bucket = bucket;
            state.counts.clear();
        }
        let full = state.counts.len() >= MAX_ACTIVE_KEYS;
        let key = (app_id.to_owned(), user_id.to_owned(), plugin_id.to_owned());
        let count = if full {
            let Some(count) = state.counts.get_mut(&key) else {
                return false;
            };
            count
        } else {
            state.counts.entry(key).or_default()
        };
        if *count >= self.max {
            return false;
        }
        *count += 1;
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn dispatch_quota_is_scoped_and_recovers() {
        let limiter = DispatchRateLimiter::new(2);
        assert!(limiter.admit("a", "u", "p"));
        assert!(limiter.admit("a", "u", "p"));
        assert!(!limiter.admit("a", "u", "p"));
        assert!(limiter.admit("b", "u", "p"));
        assert!(limiter.admit("a", "v", "p"));
        assert!(limiter.admit("a", "u", "q"));
        tokio::time::advance(WINDOW).await;
        assert!(limiter.admit("a", "u", "p"));
    }
}
