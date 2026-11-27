//! 设备交接：一台设备从「链路负责提示」转为「推送通道负责提示」。线上形状是 protobuf
//! `DeviceHandoff`，编解码只在 `crate::event::device_handoff_codec`。

wire_enum! {
    DeviceHandoffCause {
        Unspecified = 0,
        /// 客户端主动托管；确认之后才到的帧列在 pending 里。
        Parked = 1,
        /// 送达确认超时，或连接已被标为可疑。
        AckTimeout = 2,
        /// 连接断开时仍有未确认的帧。
        LinkLost = 3,
        /// 网关失联，pending 为空，由 since 起的变更决定补提示范围。
        GatewayLost = 4,
    }
}

/// 一帧还没确认的消息。
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DeviceHandoffItem {
    pub conversation_id: String,
    /// 会话 seq。
    pub seq: u64,
    /// 服务端消息 ID。
    pub message_id: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DeviceHandoff {
    pub tenant_id: String,
    pub user_id: String,
    pub device_id: String,
    pub connection_id: String,
    pub gateway_id: String,
    pub cause: DeviceHandoffCause,
    /// 网关失联时：网关租约最后可见时间，Unix epoch 毫秒。
    pub since: i64,
    /// Unix epoch 毫秒。
    pub occurred_at: i64,
    pub pending: Vec<DeviceHandoffItem>,
}
