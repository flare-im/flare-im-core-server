//! 推送信封：一条按目标路由的推送（ACK、通知、自定义数据、系统消息、能力包）。线上形状是
//! protobuf `PushEnvelope`，编解码只在 `crate::infrastructure::adapters::push_envelope_codec`。

use std::collections::HashMap;

use flare_im_core_contracts::domain::push_task::PushTaskPayloadKind;
use flare_im_core_contracts::wire_enum;

wire_enum! {
    /// 推送目标。路由只支持 `Users`。
    PushTargetType {
        Unspecified = 0,
        All = 1,
        Users = 2,
        Devices = 3,
    }
}

wire_enum! {
    /// 事件推送的投递方式。
    EventDeliveryMode {
        Unspecified = 0,
        /// 完整内联事件批。
        Inline = 1,
        /// 仅水位通知，客户端按需拉取。
        Ping = 2,
        /// 水位通知 + 小批内联事件。
        PingWithInline = 3,
    }
}

/// 信封里已编码好的网关请求。
#[derive(Clone, Debug, PartialEq)]
pub struct PushEnvelopeContent {
    pub kind: PushTaskPayloadKind,
    /// 任务的消息 ID：通知 ID、能力包的关联 ID 等，缺省为信封 ID。
    pub message_id: String,
    /// 已编码的网关请求，收件人是信封的目标用户；按 `kind` 解读。
    pub gateway_request: Vec<u8>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct PushEnvelope {
    pub envelope_id: String,
    pub app_id: String,
    pub target_type: PushTargetType,
    pub target_user_ids: Vec<String>,
    pub priority: i32,
    pub expire_at: Option<i64>,
    pub headers: HashMap<String, String>,
    /// 信封没带载荷时为 `None`，路由按参数错误拒绝。
    pub content: Option<PushEnvelopeContent>,
    /// 员工测试推送（SYSTEM 信封，`system_type` 是测试推送）时的目标设备。
    pub test: Option<TestPushTarget>,
}

/// 员工测试推送：给信封里唯一一个用户的这些设备（为空时是全部有绑定的设备）各规划一条任务，
/// 不看在线与否，不过防打扰闸门。
#[derive(Clone, Debug, Default, PartialEq)]
pub struct TestPushTarget {
    pub device_ids: Vec<String>,
}
