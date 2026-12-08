//! 执行证据与 (应用, Hook) 熔断的参数：服务私有段里的 `hook_executions`、`hook_circuit` 两张表。
//! 超出范围是配置错误（启动前报出），不静默回落默认。保留期属于 Capability，不在这里。

use std::time::Duration;

use flare_im_server_runtime::config::{Problems, Validate, ValidateContext};
use serde::Deserialize;

use super::buffer::{HookExecutionBufferSettings, sample_every};
use crate::hooks::circuit::HookCircuitPolicy;

/// 执行证据的写入参数。
#[derive(Debug, Clone, PartialEq)]
pub struct HookExecutionConfig {
    /// 关掉时不写 `hook_executions`（熔断照常）。
    pub enabled: bool,
    pub buffer_capacity: usize,
    pub batch_size: usize,
    pub flush_interval: Duration,
    /// 成功（与熔断短路）的采样比例，0 到 1。
    pub success_sample_ratio: f64,
}

impl Default for HookExecutionConfig {
    fn default() -> Self {
        HookExecutionsSection::default().config()
    }
}

impl HookExecutionConfig {
    pub fn buffer_settings(&self) -> HookExecutionBufferSettings {
        HookExecutionBufferSettings {
            capacity: self.buffer_capacity,
            batch_size: self.batch_size.min(self.buffer_capacity),
            sample_every: sample_every(self.success_sample_ratio),
        }
    }
}

/// 私有段 `hook_executions`（嵌在服务段里，字段名就叫 `hook_executions`）。
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct HookExecutionsSection {
    pub enabled: bool,
    /// 100..=1_000_000
    pub buffer_capacity: usize,
    /// 1..=5_000
    pub batch_size: usize,
    /// 50..=60_000
    pub flush_interval_ms: u64,
    /// 0..=1
    pub success_sample_ratio: f64,
}

impl Default for HookExecutionsSection {
    fn default() -> Self {
        Self {
            enabled: true,
            buffer_capacity: 10_000,
            batch_size: 500,
            flush_interval_ms: 1_000,
            success_sample_ratio: 0.01,
        }
    }
}

impl HookExecutionsSection {
    pub fn config(&self) -> HookExecutionConfig {
        HookExecutionConfig {
            enabled: self.enabled,
            buffer_capacity: self.buffer_capacity,
            batch_size: self.batch_size,
            flush_interval: Duration::from_millis(self.flush_interval_ms),
            success_sample_ratio: self.success_sample_ratio,
        }
    }
}

impl Validate for HookExecutionsSection {
    fn validate(&self, _cx: &ValidateContext<'_>, out: &mut Problems) {
        range(
            out,
            "hook_executions.buffer_capacity",
            self.buffer_capacity as u64,
            100,
            1_000_000,
        );
        range(
            out,
            "hook_executions.batch_size",
            self.batch_size as u64,
            1,
            5_000,
        );
        range(
            out,
            "hook_executions.flush_interval_ms",
            self.flush_interval_ms,
            50,
            60_000,
        );
        let r = self.success_sample_ratio;
        if !(r.is_finite() && (0.0..=1.0).contains(&r)) {
            out.push(
                "hook_executions.success_sample_ratio",
                "must be between 0 and 1",
            );
        }
    }
}

/// 私有段 `hook_circuit`（嵌在服务段里，字段名就叫 `hook_circuit`）。
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct HookCircuitSection {
    pub enabled: bool,
    /// 1..=1_000
    pub failure_threshold: u32,
    /// 1..=3_600
    pub failure_window_secs: u64,
    /// 1..=3_600
    pub open_secs: u64,
}

impl Default for HookCircuitSection {
    fn default() -> Self {
        let d = HookCircuitPolicy::default();
        Self {
            enabled: d.enabled,
            failure_threshold: d.failure_threshold,
            failure_window_secs: d.failure_window.as_secs(),
            open_secs: d.open_for.as_secs(),
        }
    }
}

impl HookCircuitSection {
    pub fn policy(&self) -> HookCircuitPolicy {
        HookCircuitPolicy {
            enabled: self.enabled,
            failure_threshold: self.failure_threshold,
            failure_window: Duration::from_secs(self.failure_window_secs),
            open_for: Duration::from_secs(self.open_secs),
        }
    }
}

impl Validate for HookCircuitSection {
    fn validate(&self, _cx: &ValidateContext<'_>, out: &mut Problems) {
        range(
            out,
            "hook_circuit.failure_threshold",
            u64::from(self.failure_threshold),
            1,
            1_000,
        );
        range(
            out,
            "hook_circuit.failure_window_secs",
            self.failure_window_secs,
            1,
            3_600,
        );
        range(out, "hook_circuit.open_secs", self.open_secs, 1, 3_600);
    }
}

fn range(out: &mut Problems, path: &str, value: u64, min: u64, max: u64) {
    if !(min..=max).contains(&value) {
        out.push(path, format!("must be between {min} and {max}"));
    }
}

/// 两组参数一起用。
#[derive(Debug, Clone, PartialEq)]
pub struct HookRuntimeSettings {
    pub executions: HookExecutionConfig,
    pub circuit: HookCircuitPolicy,
}

impl HookRuntimeSettings {
    pub fn from_sections(executions: &HookExecutionsSection, circuit: &HookCircuitSection) -> Self {
        let settings = Self {
            executions: executions.config(),
            circuit: circuit.policy(),
        };
        let executions = &settings.executions;
        let circuit = &settings.circuit;
        tracing::info!(
            executions_enabled = executions.enabled,
            buffer_capacity = executions.buffer_capacity,
            batch_size = executions.batch_size,
            flush_interval_ms = executions.flush_interval.as_millis() as u64,
            success_sample_ratio = executions.success_sample_ratio,
            success_sample_every = sample_every(executions.success_sample_ratio),
            circuit_enabled = circuit.enabled,
            circuit_failure_threshold = circuit.failure_threshold,
            circuit_failure_window_secs = circuit.failure_window.as_secs(),
            circuit_open_secs = circuit.open_for.as_secs(),
            "hook execution evidence and circuit settings loaded"
        );
        settings
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_match_policy_defaults() {
        let settings = HookRuntimeSettings::from_sections(
            &HookExecutionsSection::default(),
            &HookCircuitSection::default(),
        );
        assert_eq!(settings.executions, HookExecutionConfig::default());
        assert_eq!(settings.circuit, HookCircuitPolicy::default());
        assert_eq!(settings.executions.buffer_settings().sample_every, 100);
    }

    #[test]
    fn sections_parse_and_reject_unknown_keys() {
        let s: HookExecutionsSection = toml::from_str(
            "enabled = false\nbuffer_capacity = 2000\nsuccess_sample_ratio = 0.25\n",
        )
        .unwrap();
        assert!(!s.enabled);
        assert_eq!(s.config().buffer_settings().sample_every, 4);
        assert!(toml::from_str::<HookCircuitSection>("open_sec = 5\n").is_err());
    }
}
