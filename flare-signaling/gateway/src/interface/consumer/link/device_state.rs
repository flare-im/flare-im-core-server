//! DEVICE_STATE 上报 → 领域 [`DeviceStateUpdate`]。

use std::time::Duration;

use flare_im_core_protocol::common::{DeviceAppState, DeviceAttention, DeviceStateReport};

use crate::domain::aggregate::{AppState, Attention, DeviceLinkState, DeviceStateUpdate};

/// 状态缺省或是本版本不认识的值时返回 `None`：这样的上报无法生效，不能当它已经应用。
/// 注意力是附带信息，不认识的值按未知处理。
pub(super) fn device_state_update(report: &DeviceStateReport) -> Option<DeviceStateUpdate> {
    let app_state = match DeviceAppState::try_from(report.state).ok()? {
        DeviceAppState::Unspecified => return None,
        DeviceAppState::Active => AppState::Active,
        DeviceAppState::Standby => AppState::Standby,
        DeviceAppState::Parking => AppState::Parking,
        DeviceAppState::Deferred => AppState::Deferred,
    };
    let attention = match DeviceAttention::try_from(report.attention) {
        Ok(DeviceAttention::Attentive) => Attention::Attentive,
        Ok(DeviceAttention::Idle) => Attention::Idle,
        Ok(DeviceAttention::Unspecified) | Err(_) => Attention::Unspecified,
    };
    Some(DeviceStateUpdate {
        state: DeviceLinkState {
            app_state,
            attention,
        },
        badge: report.badge,
        heartbeat_interval: (report.heartbeat_interval_sec > 0)
            .then(|| Duration::from_secs(u64::from(report.heartbeat_interval_sec))),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn report(state: DeviceAppState, attention: DeviceAttention) -> DeviceStateReport {
        DeviceStateReport {
            state: state as i32,
            attention: attention as i32,
            badge: 3,
            reported_at: 1_794_000_000_000,
            heartbeat_interval_sec: 0,
        }
    }

    fn state(update: Option<DeviceStateUpdate>) -> Option<DeviceLinkState> {
        update.map(|update| update.state)
    }

    #[test]
    fn a_report_without_a_known_state_cannot_be_applied() {
        assert_eq!(
            device_state_update(&report(DeviceAppState::Standby, DeviceAttention::Idle)),
            Some(DeviceStateUpdate {
                state: DeviceLinkState {
                    app_state: AppState::Standby,
                    attention: Attention::Idle,
                },
                badge: 3,
                heartbeat_interval: None,
            })
        );
        assert_eq!(device_state_update(&DeviceStateReport::default()), None);
        assert_eq!(
            device_state_update(&DeviceStateReport {
                state: 99,
                ..Default::default()
            }),
            None
        );
        assert_eq!(
            state(device_state_update(&report(
                DeviceAppState::Deferred,
                DeviceAttention::Unspecified
            ))),
            Some(DeviceLinkState {
                app_state: AppState::Deferred,
                attention: Attention::Unspecified,
            })
        );
        // 注意力是附带信息：不认识的值不影响状态生效。
        assert_eq!(
            state(device_state_update(&DeviceStateReport {
                state: DeviceAppState::Active as i32,
                attention: 99,
                ..Default::default()
            })),
            Some(DeviceLinkState::FOREGROUND)
        );
    }

    /// 心跳间隔 0 是不声明（旧客户端），其余按秒带进领域。
    #[test]
    fn a_zero_heartbeat_interval_is_not_declared() {
        let declared = |secs| {
            device_state_update(&DeviceStateReport {
                heartbeat_interval_sec: secs,
                ..report(DeviceAppState::Standby, DeviceAttention::Idle)
            })
            .and_then(|update| update.heartbeat_interval)
        };
        assert_eq!(declared(0), None);
        assert_eq!(declared(540), Some(Duration::from_secs(540)));
    }

    /// 领域枚举的取值就是线上编码：下游请求与应答直接 `as i32`。
    #[test]
    fn the_domain_codes_match_the_wire_codes() {
        for (domain, wire) in [
            (AppState::Active, DeviceAppState::Active),
            (AppState::Standby, DeviceAppState::Standby),
            (AppState::Parking, DeviceAppState::Parking),
            (AppState::Deferred, DeviceAppState::Deferred),
        ] {
            assert_eq!(domain as i32, wire as i32);
        }
        for (domain, wire) in [
            (Attention::Unspecified, DeviceAttention::Unspecified),
            (Attention::Attentive, DeviceAttention::Attentive),
            (Attention::Idle, DeviceAttention::Idle),
        ] {
            assert_eq!(domain as i32, wire as i32);
        }
    }
}
