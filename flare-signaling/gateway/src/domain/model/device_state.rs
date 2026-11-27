//! 设备链路状态值对象
//!
//! 一条连接背后的应用处于前台、后台（自己提示或把提示交给推送通道）还是即将被挂起（托管中），
//! 以及用户是否正在操作。网关据此决定：可提示的下行帧还写不写给这条连接、要不要等送达确认、
//! 等多久。

use std::collections::HashMap;

use crate::domain::constants::METADATA_KEY_DEVICE_STATE;

/// 应用状态。取值与客户端协议的编码一致（`as i32` 即线上编码）；客户端没报或报了不认识的值
/// 不构成状态。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AppState {
    /// 前台：核心在应用内提示
    Active = 1,
    /// 后台、链路保留、本进程能自己发系统通知：送达确认超时则转推送
    Standby = 2,
    /// 即将被挂起：提示交给推送通道，客户端随后关闭链路
    Parking = 3,
    /// 后台、链路保留、但本进程不能自己提示：提示由推送通道负责
    Deferred = 4,
}

/// 用户注意力。取值与客户端协议的编码一致。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Attention {
    Unspecified = 0,
    /// 有输入焦点且近期有操作
    Attentive = 1,
    /// 窗口在前台但一段时间没有操作
    Idle = 2,
}

/// 客户端经 DEVICE_STATE 报来、已经能生效的一次设备状态。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeviceStateUpdate {
    pub state: DeviceLinkState,
    /// 设备当前的未读总数，作为服务端角标的基线
    pub badge: u32,
}

/// 设备链路状态：应用状态 + 用户注意力。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeviceLinkState {
    pub app_state: AppState,
    pub attention: Attention,
}

impl DeviceLinkState {
    /// 客户端没报状态时的取值：前台，注意力未知。
    pub const FOREGROUND: Self = Self {
        app_state: AppState::Active,
        attention: Attention::Unspecified,
    };

    /// CONNECT 元数据里的建连状态：小写文本 `active`（前台）、`standby`（后台，本进程自己提示）
    /// 或 `deferred`（后台，提示交给推送通道）。CONNECT 只带状态本身，注意力与角标由连上之后的
    /// DEVICE_STATE 补齐：明说在前台的按用户正在操作算，后台的注意力未知；缺省或其他值按前台、
    /// 注意力未知处理。
    pub fn from_connect_value(value: Option<&str>) -> Self {
        match value {
            Some("active") => Self {
                app_state: AppState::Active,
                attention: Attention::Attentive,
            },
            Some("standby") => Self {
                app_state: AppState::Standby,
                attention: Attention::Unspecified,
            },
            Some("deferred") => Self {
                app_state: AppState::Deferred,
                attention: Attention::Unspecified,
            },
            _ => Self::FOREGROUND,
        }
    }

    /// 从连接元数据读建连时的状态（CONNECT 设备元数据里的 `device_state`）。
    pub fn from_connection_metadata(metadata: Option<&HashMap<String, String>>) -> Self {
        Self::from_connect_value(
            metadata
                .and_then(|metadata| metadata.get(METADATA_KEY_DEVICE_STATE))
                .map(String::as_str),
        )
    }

    /// 托管中：客户端即将关闭链路，提示已经交给推送通道。
    pub fn is_parking(&self) -> bool {
        self.app_state == AppState::Parking
    }

    /// 后台、链路保留，但进程不能自己提示：帧照常下发，提示由推送路由在路由时直接推送，
    /// 这条链路上的帧不需要等送达确认。
    pub fn is_deferred(&self) -> bool {
        self.app_state == AppState::Deferred
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_connect_value_is_plain_lower_case_text() {
        assert_eq!(
            DeviceLinkState::from_connect_value(Some("active")),
            DeviceLinkState {
                app_state: AppState::Active,
                attention: Attention::Attentive,
            }
        );
        let standby = DeviceLinkState::from_connect_value(Some("standby"));
        assert_eq!(
            standby,
            DeviceLinkState {
                app_state: AppState::Standby,
                attention: Attention::Unspecified,
            }
        );
        assert!(!standby.is_parking());
        assert!(!standby.is_deferred());
        let deferred = DeviceLinkState::from_connect_value(Some("deferred"));
        assert_eq!(
            deferred,
            DeviceLinkState {
                app_state: AppState::Deferred,
                attention: Attention::Unspecified,
            }
        );
        assert!(deferred.is_deferred());

        // 缺省或其他任何值（含大小写不对的、托管）按前台处理。
        for value in [
            None,
            Some(""),
            Some("Active"),
            Some("STANDBY"),
            Some("Deferred"),
            Some("parking"),
        ] {
            assert_eq!(
                DeviceLinkState::from_connect_value(value),
                DeviceLinkState::FOREGROUND,
                "{value:?}"
            );
        }
    }

    #[test]
    fn the_connect_state_is_read_from_connection_metadata() {
        let metadata =
            HashMap::from([(METADATA_KEY_DEVICE_STATE.to_string(), "standby".to_string())]);
        assert_eq!(
            DeviceLinkState::from_connection_metadata(Some(&metadata)).app_state,
            AppState::Standby
        );
        assert_eq!(
            DeviceLinkState::from_connection_metadata(Some(&HashMap::new())),
            DeviceLinkState::FOREGROUND
        );
        assert_eq!(
            DeviceLinkState::from_connection_metadata(None),
            DeviceLinkState::FOREGROUND
        );
    }
}
