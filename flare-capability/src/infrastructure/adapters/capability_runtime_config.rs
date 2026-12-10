//! `CapabilityService` 生产运行时参数：`services.capability.runtime`。

use std::time::Duration;

use flare_im_server_runtime::config::{Problems, Validate, ValidateContext};
use serde::Deserialize;

/// 能力 gRPC 的运行时护栏：负载、超时、滥用防护。
#[derive(Debug, Clone)]
pub struct CapabilityRuntimeConfig {
    /// `Dispatch.payload_json` 最大字节数（UTF-8）。
    pub max_payload_json_bytes: usize,
    /// 单次 `Dispatch` 端到端超时。
    pub dispatch_timeout: Duration,
    /// 每 `(app_id, user_id, plugin_id)` 每分钟最多 `Dispatch` 次数。
    pub dispatch_max_per_minute: u32,
    /// 插件远程调用超时。
    pub plugin_call_timeout: Duration,
}

/// `services.capability.runtime` 的配置形状。
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CapabilityRuntimeSettings {
    /// 1..=16 MiB。
    #[serde(default = "default_max_payload_json_bytes")]
    pub max_payload_json_bytes: usize,
    /// 1000..=120000。
    #[serde(default = "default_dispatch_timeout_ms")]
    pub dispatch_timeout_ms: u64,
    /// 1..=100000。
    #[serde(default = "default_dispatch_max_per_minute")]
    pub dispatch_max_per_minute: u32,
    /// 200..=60000。
    #[serde(default = "default_plugin_call_timeout_ms")]
    pub plugin_call_timeout_ms: u64,
}

fn default_max_payload_json_bytes() -> usize {
    1_048_576
}
fn default_dispatch_timeout_ms() -> u64 {
    25_000
}
fn default_dispatch_max_per_minute() -> u32 {
    120
}
fn default_plugin_call_timeout_ms() -> u64 {
    5_000
}

impl Default for CapabilityRuntimeSettings {
    fn default() -> Self {
        Self {
            max_payload_json_bytes: default_max_payload_json_bytes(),
            dispatch_timeout_ms: default_dispatch_timeout_ms(),
            dispatch_max_per_minute: default_dispatch_max_per_minute(),
            plugin_call_timeout_ms: default_plugin_call_timeout_ms(),
        }
    }
}

impl Validate for CapabilityRuntimeSettings {
    fn validate(&self, _cx: &ValidateContext<'_>, out: &mut Problems) {
        if !(1..=16 * 1024 * 1024).contains(&self.max_payload_json_bytes) {
            out.push("max_payload_json_bytes", "must be between 1 and 16777216");
        }
        if !(1_000..=120_000).contains(&self.dispatch_timeout_ms) {
            out.push("dispatch_timeout_ms", "must be between 1000 and 120000");
        }
        if !(1..=100_000).contains(&self.dispatch_max_per_minute) {
            out.push("dispatch_max_per_minute", "must be between 1 and 100000");
        }
        if !(200..=60_000).contains(&self.plugin_call_timeout_ms) {
            out.push("plugin_call_timeout_ms", "must be between 200 and 60000");
        }
    }
}

impl From<&CapabilityRuntimeSettings> for CapabilityRuntimeConfig {
    fn from(settings: &CapabilityRuntimeSettings) -> Self {
        Self {
            max_payload_json_bytes: settings.max_payload_json_bytes,
            dispatch_timeout: Duration::from_millis(settings.dispatch_timeout_ms),
            dispatch_max_per_minute: settings.dispatch_max_per_minute,
            plugin_call_timeout: Duration::from_millis(settings.plugin_call_timeout_ms),
        }
    }
}
