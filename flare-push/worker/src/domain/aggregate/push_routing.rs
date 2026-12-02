//! 在线设备展开成推送目标、按网关分组、算出每个网关的收件人（纯编排，无 I/O）。

use std::collections::{HashMap, HashSet};

use super::model::{GatewayAudience, GatewayPushTarget, OnlineDevice};

/// 用户的每台在线设备都是一个推送目标。
pub fn select_push_targets(devices: &[OnlineDevice], user_id: &str) -> Vec<GatewayPushTarget> {
    devices
        .iter()
        .map(|d| GatewayPushTarget {
            user_id: user_id.to_string(),
            device_id: d.device_id.clone(),
            gateway_id: d.gateway_id.clone(),
        })
        .collect()
}

pub fn partition_targets_by_gateway(
    targets: &[GatewayPushTarget],
) -> HashMap<String, Vec<GatewayPushTarget>> {
    let mut m: HashMap<String, Vec<GatewayPushTarget>> = HashMap::new();
    for t in targets {
        if t.gateway_id.is_empty() {
            tracing::warn!(
                user_id = %t.user_id,
                device_id = %t.device_id,
                "skip push target: empty gateway_id"
            );
            continue;
        }
        m.entry(t.gateway_id.clone()).or_default().push(t.clone());
    }
    m
}

/// 一个网关上的收件人：请求里的用户与该网关上的目标取交集（交集为空时用目标用户），设备限定为该网关上的目标设备。
pub fn gateway_audience(
    base_user_ids: &[String],
    gateway_targets: &[GatewayPushTarget],
) -> GatewayAudience {
    let user_set: HashSet<String> = gateway_targets.iter().map(|t| t.user_id.clone()).collect();
    let filtered: Vec<String> = base_user_ids
        .iter()
        .filter(|u| user_set.contains(*u))
        .cloned()
        .collect();
    let user_ids = if filtered.is_empty() {
        user_set.into_iter().collect()
    } else {
        filtered
    };
    GatewayAudience {
        user_ids,
        device_ids: gateway_targets
            .iter()
            .map(|t| t.device_id.clone())
            .collect(),
    }
}
