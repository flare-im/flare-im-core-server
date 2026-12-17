//! 推送投递健康：每个应用每个厂商每小时一个计数桶，用来回答「这个厂商最近还能不能推」。
//!
//! push-worker 在记决策链 `vendor` 那一环的同一处累加；push-proxy 读最近 1 个和 24 个桶求和。
//! 桶在推送 Redis 里留 25 小时：
//!
//! - `push:health:{app}:{provider}:{yyyymmddhh}`：HASH，小时取 UTC。字段 `ok`、`fail`、`dead`
//!   是计数，`last_code`、`last_at` 是这个小时最近一次失败的厂商原因码与时刻（Unix 毫秒）。
//!
//! 这里只有纯模型：键、字段与汇总。写入在 service-kit 的 `push_trace` 记录器，读取在
//! push-proxy。桶里只有计数和厂商原因码，没有令牌、凭据、用户或消息内容。

use std::collections::HashMap;

/// 桶留多久（秒）：24 小时的窗口再多一小时，读最早那个桶时它还在。
pub const PUSH_HEALTH_TTL_SECS: u64 = 90_000;

/// 「最近 24 小时」读多少个小时桶（含当前小时）。
pub const PUSH_HEALTH_DAY_BUCKETS: usize = 24;

/// 有健康计数的厂商，也是答复里各行的顺序。
pub const PUSH_HEALTH_PROVIDERS: [&str; 4] = ["apns", "fcm", "getui", "jpush"];

pub const FIELD_OK: &str = "ok";
pub const FIELD_FAIL: &str = "fail";
pub const FIELD_DEAD: &str = "dead";
pub const FIELD_LAST_CODE: &str = "last_code";
pub const FIELD_LAST_AT: &str = "last_at";

/// 原因码最多存多少字节：厂商的原因码都很短，超长的截掉，桶不会被异常应答撑大。
const LAST_CODE_MAX_BYTES: usize = 64;

/// 一次厂商调用的结果在健康桶里记成什么。
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HealthMark {
    /// 厂商受理。
    Success,
    /// 失败，并把原因码记为这个小时最近一次失败。
    Failure { code: String },
    /// 令牌已失效：记一次失败和一个死令牌，不改最近一次失败的原因码。
    DeadToken,
}

impl HealthMark {
    /// 写入时存的原因码：去掉首尾空白，只留可见 ASCII，截到上限。
    pub fn stored_code(code: &str) -> String {
        code.trim()
            .chars()
            .filter(char::is_ascii_graphic)
            .take(LAST_CODE_MAX_BYTES)
            .collect()
    }
}

/// `at_ms` 所在的小时（UTC），`yyyymmddhh`。时刻越界时取纪元那一小时。
pub fn health_hour(at_ms: i64) -> String {
    chrono::DateTime::from_timestamp_millis(at_ms)
        .unwrap_or_default()
        .format("%Y%m%d%H")
        .to_string()
}

/// 从 `now_ms` 所在小时往回数 `count` 个小时，当前小时在最前。
pub fn recent_hours(now_ms: i64, count: usize) -> Vec<String> {
    const HOUR_MS: i64 = 3_600_000;
    (0..count as i64)
        .map(|back| health_hour(now_ms - back * HOUR_MS))
        .collect()
}

/// 一个厂商一个小时的桶：`push:health:{app}:{provider}:{hour}`。
pub fn health_key(app_id: &str, provider: &str, hour: &str) -> String {
    format!("push:health:{app_id}:{provider}:{hour}")
}

/// 一段时间里的计数。死令牌同时计入失败。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct HealthCounts {
    pub success: u32,
    pub failure: u32,
    pub dead_tokens: u32,
}

impl HealthCounts {
    fn add(&mut self, other: HealthCounts) {
        self.success = self.success.saturating_add(other.success);
        self.failure = self.failure.saturating_add(other.failure);
        self.dead_tokens = self.dead_tokens.saturating_add(other.dead_tokens);
    }
}

/// 读回的一个小时桶。缺的桶（过期或没调用过）是默认值。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HealthBucket {
    pub counts: HealthCounts,
    pub last_code: Option<String>,
    pub last_at_ms: Option<i64>,
}

impl HealthBucket {
    /// 由 HGETALL 的结果得出。读不懂的计数按零，没有时刻的原因码不算。
    pub fn from_fields(fields: &HashMap<String, String>) -> Self {
        let count = |name: &str| {
            fields
                .get(name)
                .and_then(|value| value.parse::<u32>().ok())
                .unwrap_or(0)
        };
        let last_at_ms = fields
            .get(FIELD_LAST_AT)
            .and_then(|value| value.parse::<i64>().ok());
        let last_code = fields
            .get(FIELD_LAST_CODE)
            .filter(|code| !code.is_empty() && last_at_ms.is_some())
            .cloned();
        Self {
            counts: HealthCounts {
                success: count(FIELD_OK),
                failure: count(FIELD_FAIL),
                dead_tokens: count(FIELD_DEAD),
            },
            last_at_ms: last_code.as_ref().and(last_at_ms),
            last_code,
        }
    }
}

/// 一个厂商的汇总。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ProviderHealth {
    pub provider: String,
    pub last_hour: HealthCounts,
    pub last_day: HealthCounts,
    pub last_error_code: Option<String>,
    pub last_error_at_ms: Option<i64>,
}

impl ProviderHealth {
    /// 汇总一个厂商的桶：`buckets[0]` 是当前小时，其余是往回的小时。最近一次失败取各桶里时刻最晚的。
    pub fn summarize(provider: &str, buckets: &[HealthBucket]) -> Self {
        let mut health = Self {
            provider: provider.to_string(),
            last_hour: buckets
                .first()
                .map(|bucket| bucket.counts)
                .unwrap_or_default(),
            ..Self::default()
        };
        for bucket in buckets {
            health.last_day.add(bucket.counts);
            if let (Some(code), Some(at)) = (&bucket.last_code, bucket.last_at_ms)
                && health.last_error_at_ms.is_none_or(|latest| at > latest)
            {
                health.last_error_code = Some(code.clone());
                health.last_error_at_ms = Some(at);
            }
        }
        health
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fields(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn keys_follow_the_documented_layout_with_utc_hours() {
        // 2024-11-12 08:26:40 UTC。
        assert_eq!(health_hour(1_731_400_000_000), "2024111208");
        assert_eq!(
            health_key("app-1", "apns", "2024111208"),
            "push:health:app-1:apns:2024111208"
        );
        assert_eq!(
            recent_hours(1_731_400_000_000, 3),
            vec!["2024111208", "2024111207", "2024111206"]
        );
        // 跨日。
        assert_eq!(
            recent_hours(1_731_369_600_000, 2),
            vec!["2024111200", "2024111123"]
        );
        assert_eq!(recent_hours(0, PUSH_HEALTH_DAY_BUCKETS).len(), 24);
    }

    #[test]
    fn the_ttl_outlives_the_day_window() {
        assert!(PUSH_HEALTH_TTL_SECS > (PUSH_HEALTH_DAY_BUCKETS as u64) * 3_600);
        assert_eq!(PUSH_HEALTH_TTL_SECS, 25 * 3_600);
    }

    #[test]
    fn a_bucket_reads_counts_and_ignores_a_code_without_a_time() {
        let bucket = HealthBucket::from_fields(&fields(&[
            ("ok", "5"),
            ("fail", "2"),
            ("dead", "1"),
            ("last_code", "BadDeviceToken"),
            ("last_at", "1700"),
        ]));
        assert_eq!(
            bucket.counts,
            HealthCounts {
                success: 5,
                failure: 2,
                dead_tokens: 1
            }
        );
        assert_eq!(bucket.last_code.as_deref(), Some("BadDeviceToken"));
        assert_eq!(bucket.last_at_ms, Some(1700));

        let broken = HealthBucket::from_fields(&fields(&[("ok", "x"), ("last_code", "E")]));
        assert_eq!(broken, HealthBucket::default());
    }

    #[test]
    fn a_summary_takes_the_current_hour_and_the_latest_failure_of_the_day() {
        let hour = |ok, fail, dead, code: Option<(&str, i64)>| HealthBucket {
            counts: HealthCounts {
                success: ok,
                failure: fail,
                dead_tokens: dead,
            },
            last_code: code.map(|(c, _)| c.to_string()),
            last_at_ms: code.map(|(_, at)| at),
        };
        let buckets = [
            hour(3, 1, 0, Some(("Unregistered", 300))),
            HealthBucket::default(),
            hour(10, 4, 2, Some(("InvalidProviderToken", 500))),
        ];
        let health = ProviderHealth::summarize("apns", &buckets);
        assert_eq!(health.provider, "apns");
        assert_eq!(
            health.last_hour,
            HealthCounts {
                success: 3,
                failure: 1,
                dead_tokens: 0
            }
        );
        assert_eq!(
            health.last_day,
            HealthCounts {
                success: 13,
                failure: 5,
                dead_tokens: 2
            }
        );
        // 最近一次失败按时刻取，不按桶的先后。
        assert_eq!(
            health.last_error_code.as_deref(),
            Some("InvalidProviderToken")
        );
        assert_eq!(health.last_error_at_ms, Some(500));

        let empty = ProviderHealth::summarize("fcm", &[]);
        assert_eq!(empty.last_day, HealthCounts::default());
        assert!(empty.last_error_code.is_none());
    }

    #[test]
    fn stored_codes_are_short_visible_ascii() {
        assert_eq!(
            HealthMark::stored_code(" Bad Device\nToken "),
            "BadDeviceToken"
        );
        assert_eq!(HealthMark::stored_code(&"x".repeat(200)).len(), 64);
        assert_eq!(HealthMark::stored_code("令牌失效"), "");
    }
}
