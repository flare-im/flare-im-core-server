//! 员工测试推送：给一个用户的推送绑定发固定文案的测试通知，从决策链里取各设备的厂商结果。
//!
//! 测试推送经 push-server 规划（每条绑定一条任务）、push-worker 投递；结果就是 worker 记在决策链
//! `vendor` 那一环的 `provider`、`outcome`、`code`，决策链的键是测试推送的标识。结果里没有令牌、
//! 凭据或内容。

use std::collections::BTreeMap;
use std::time::Duration;

use flare_im_core_contracts::push_trace::{PushTraceEntry, TraceStage};
use sha2::{Digest, Sha256};

/// 每个应用每分钟最多发几次测试推送。
pub const TEST_PUSH_PER_MINUTE: u64 = 6;

/// 最多等多久拿厂商结果。
pub const TEST_PUSH_WAIT: Duration = Duration::from_secs(8);

/// 两次读决策链之间隔多久。
pub const TEST_PUSH_POLL_INTERVAL: Duration = Duration::from_millis(400);

/// `vendor` 那一环里不是结果的步骤：换到下一条绑定、留给摘要合并。
const NOT_A_RESULT: [&str; 2] = ["switched", "coalesced"];

/// 一个用户在本应用里有推送绑定的一台设备。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BoundDevice {
    pub device_id: String,
    pub provider: String,
}

/// 一台设备的厂商结果。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TestPushResult {
    pub device_id: String,
    pub provider: String,
    pub outcome: String,
    pub code: String,
}

/// 一次测试推送的结果：等到结果的设备，以及还有没有设备没等到。
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TestPushOutcome {
    pub results: Vec<TestPushResult>,
    pub pending: bool,
}

/// 测试推送失败的原因。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TestPushError {
    /// 本应用这一分钟的次数用完了。
    RateLimited,
    /// 这个用户（或点名的设备）在本应用里没有推送绑定。
    NoBinding,
    /// 推送 Redis 或推送 Topic 不可用。
    Unavailable,
}

/// 本分钟第 `count` 次测试推送放不放行。
pub fn rate_decision(count: u64) -> Result<(), TestPushError> {
    if count > TEST_PUSH_PER_MINUTE {
        Err(TestPushError::RateLimited)
    } else {
        Ok(())
    }
}

/// 测试推送的标识，也是决策链的键：由应用与幂等键算出，网关重试同一个请求时得到同一个标识，
/// 下游按它算出的任务幂等键去重，不会再发一遍。
pub fn test_push_id(app_id: &str, idempotency_key: &str) -> String {
    let digest = Sha256::new()
        .chain_update(app_id.as_bytes())
        .chain_update([0u8])
        .chain_update(idempotency_key.as_bytes())
        .finalize();
    let hex: String = digest[..16]
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    format!("push-test-{hex}")
}

/// 这些设备（去重后）在决策链里的最新厂商结果。每台设备取时刻最晚的一条结果；还没有结果的
/// 设备让 `pending` 为真。
pub fn outcome_from_trace(devices: &[String], entries: &[PushTraceEntry]) -> TestPushOutcome {
    let mut latest: BTreeMap<&str, &PushTraceEntry> = BTreeMap::new();
    for entry in entries {
        if entry.stage != TraceStage::Vendor
            || !devices.contains(&entry.device_id)
            || entry
                .fields
                .get("outcome")
                .is_none_or(|outcome| NOT_A_RESULT.contains(&outcome.as_str()))
        {
            continue;
        }
        let slot = latest.entry(entry.device_id.as_str()).or_insert(entry);
        if entry.at_ms >= slot.at_ms {
            *slot = entry;
        }
    }
    let field =
        |entry: &PushTraceEntry, name: &str| entry.fields.get(name).cloned().unwrap_or_default();
    TestPushOutcome {
        pending: devices
            .iter()
            .any(|device| !latest.contains_key(device.as_str())),
        results: latest
            .into_values()
            .map(|entry| TestPushResult {
                device_id: entry.device_id.clone(),
                provider: field(entry, "provider"),
                outcome: field(entry, "outcome"),
                code: field(entry, "code"),
            })
            .collect(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn vendor(at: i64, device: &str, provider: &str, outcome: &str, code: &str) -> PushTraceEntry {
        let entry = PushTraceEntry::new(at, TraceStage::Vendor, device)
            .with("provider", provider)
            .with("outcome", outcome);
        if code.is_empty() {
            entry
        } else {
            entry.with("code", code)
        }
    }

    #[test]
    fn six_tests_a_minute_pass_and_the_seventh_is_refused() {
        for count in 1..=6 {
            assert_eq!(rate_decision(count), Ok(()));
        }
        assert_eq!(rate_decision(7), Err(TestPushError::RateLimited));
    }

    #[test]
    fn the_id_is_stable_per_app_and_key() {
        let id = test_push_id("app-1", "idem-1");
        assert_eq!(id, test_push_id("app-1", "idem-1"));
        assert_ne!(id, test_push_id("app-2", "idem-1"));
        assert_ne!(id, test_push_id("app-1", "idem-2"));
        assert!(id.starts_with("push-test-") && id.len() == "push-test-".len() + 32);
    }

    #[test]
    fn each_device_reports_its_latest_vendor_result() {
        let devices = vec!["phone".to_string(), "tablet".to_string()];
        let entries = vec![
            vendor(10, "phone", "getui", "retryable", "503"),
            vendor(11, "phone", "fcm", "switched", "getui"),
            vendor(20, "phone", "fcm", "accepted", ""),
            vendor(15, "tablet", "apns", "invalid_token", "BadDeviceToken"),
            // 别的设备、别的环节不算。
            vendor(16, "desktop", "apns", "accepted", ""),
            PushTraceEntry::new(5, TraceStage::Task, "tablet"),
        ];
        let outcome = outcome_from_trace(&devices, &entries);
        assert!(!outcome.pending);
        assert_eq!(
            outcome.results,
            vec![
                TestPushResult {
                    device_id: "phone".into(),
                    provider: "fcm".into(),
                    outcome: "accepted".into(),
                    code: String::new(),
                },
                TestPushResult {
                    device_id: "tablet".into(),
                    provider: "apns".into(),
                    outcome: "invalid_token".into(),
                    code: "BadDeviceToken".into(),
                },
            ]
        );
    }

    #[test]
    fn a_device_with_only_steps_or_nothing_is_pending() {
        let devices = vec!["phone".to_string(), "tablet".to_string()];
        let entries = vec![vendor(10, "phone", "fcm", "switched", "getui")];
        let outcome = outcome_from_trace(&devices, &entries);
        assert!(outcome.pending);
        assert!(outcome.results.is_empty());
    }
}
