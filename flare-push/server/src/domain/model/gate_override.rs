//! 闸门参数的租户覆盖：在规则缺省值上叠加，再经规则自己的校验。

use flare_im_notify_rules::{GateConfig, Ladder};
use serde::Deserialize;

/// 闸门参数的租户覆盖。字段名与规则的 `GateConfig` 相同，阶梯写成毫秒数组；没写的字段用缺省值。
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GateOverride {
    #[serde(default)]
    pub quiet_ladder: Option<Vec<u32>>,
    #[serde(default)]
    pub loud_ladder_direct: Option<Vec<u32>>,
    #[serde(default)]
    pub loud_ladder_group: Option<Vec<u32>>,
    #[serde(default)]
    pub digest_ladder: Option<Vec<u32>>,
    #[serde(default)]
    pub slot_idle_expiry_ms: Option<i64>,
    #[serde(default)]
    pub loud_bucket_capacity: Option<u8>,
    #[serde(default)]
    pub loud_bucket_refill_ms: Option<i64>,
    #[serde(default)]
    pub device_min_loud_gap_ms: Option<i64>,
    #[serde(default)]
    pub digest_enter_conversations: Option<u8>,
    #[serde(default)]
    pub digest_enter_window_ms: Option<i64>,
    #[serde(default)]
    pub digest_exit_window_ms: Option<i64>,
    #[serde(default)]
    pub vendor_cap: Option<u8>,
    #[serde(default)]
    pub vendor_cap_window_ms: Option<i64>,
}

fn ladder(name: &str, steps: Option<&Vec<u32>>, current: Ladder) -> Result<Ladder, String> {
    match steps {
        None => Ok(current),
        Some(steps) => Ladder::new(steps).ok_or_else(|| format!("{name} is not a valid ladder")),
    }
}

impl GateOverride {
    /// 把覆盖叠到 `base` 上，再经 `GateConfig::validate` 检查。
    pub fn apply(&self, base: GateConfig) -> Result<GateConfig, String> {
        let mut config = base;
        config.quiet_ladder = ladder(
            "quiet_ladder",
            self.quiet_ladder.as_ref(),
            config.quiet_ladder,
        )?;
        config.loud_ladder_direct = ladder(
            "loud_ladder_direct",
            self.loud_ladder_direct.as_ref(),
            config.loud_ladder_direct,
        )?;
        config.loud_ladder_group = ladder(
            "loud_ladder_group",
            self.loud_ladder_group.as_ref(),
            config.loud_ladder_group,
        )?;
        config.digest_ladder = ladder(
            "digest_ladder",
            self.digest_ladder.as_ref(),
            config.digest_ladder,
        )?;
        if let Some(value) = self.slot_idle_expiry_ms {
            config.slot_idle_expiry_ms = value;
        }
        if let Some(value) = self.loud_bucket_capacity {
            config.loud_bucket_capacity = value;
        }
        if let Some(value) = self.loud_bucket_refill_ms {
            config.loud_bucket_refill_ms = value;
        }
        if let Some(value) = self.device_min_loud_gap_ms {
            config.device_min_loud_gap_ms = value;
        }
        if let Some(value) = self.digest_enter_conversations {
            config.digest_enter_conversations = value;
        }
        if let Some(value) = self.digest_enter_window_ms {
            config.digest_enter_window_ms = value;
        }
        if let Some(value) = self.digest_exit_window_ms {
            config.digest_exit_window_ms = value;
        }
        if let Some(value) = self.vendor_cap {
            config.vendor_cap = value;
        }
        if let Some(value) = self.vendor_cap_window_ms {
            config.vendor_cap_window_ms = value;
        }
        config.validate().map_err(|error| error.to_string())?;
        Ok(config)
    }
}
