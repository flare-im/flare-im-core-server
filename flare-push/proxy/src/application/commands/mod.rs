//! 推送代理的命令：入队、设备绑定、到达回执、员工测试推送。

use crate::domain::PushSubmissionKind;
use crate::domain::aggregate::device_binding::{DeviceRegistration, RevocationScope};

/// 入队一次推送：整包编码的请求，代理不解释内容。
#[derive(Debug, Clone)]
pub struct SubmitPush {
    pub kind: PushSubmissionKind,
    pub user_count: usize,
    pub encoded: Vec<u8>,
}

/// 登记一台设备的推送绑定（应用取自已验证上下文）。
#[derive(Debug, Clone)]
pub struct RegisterDeviceBinding {
    pub app_id: String,
    pub registration: DeviceRegistration,
    pub expected_version: String,
    pub expires_at_ms: i64,
}

/// 查看一个设备槽位的绑定。登记库核对时会刷新活跃时间，所以走命令侧。
#[derive(Debug, Clone)]
pub struct InspectDeviceBinding {
    pub app_id: String,
    pub user_id: String,
    pub provider: String,
    /// 已去掉首尾空白，与登记时一致。
    pub device_id: String,
    pub binding_id: String,
}

/// 服务端吊销应用里一个范围的绑定。
#[derive(Debug, Clone)]
pub struct RevokeDeviceBindings {
    pub app_id: String,
    pub scope: RevocationScope,
    pub registered_before: i64,
    /// 只用于诊断。
    pub reason: String,
}

/// 一条校验过的到达回执。通道与来路是固定的小集合，处置认不出时记为 `other`。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AcceptedReceipt {
    pub conversation_id: String,
    pub message_id: String,
    pub seq: u64,
    pub provider: &'static str,
    pub path: &'static str,
    pub disposition: String,
    pub received_at_ms: i64,
}

/// 一台设备上报的一批到达回执（认不出的已在入口跳过）。
#[derive(Debug, Clone)]
pub struct ReportPushReceipts {
    pub app_id: String,
    pub user_id: String,
    pub device_id: String,
    /// 已按指标标签规则清洗。
    pub app_version: String,
    pub receipts: Vec<AcceptedReceipt>,
}

/// 员工给本应用一个用户发测试推送（应用取自已验证的员工上下文）。
#[derive(Debug, Clone)]
pub struct SendTestPush {
    pub app_id: String,
    pub user_id: String,
    /// 只发这一台；`None` 时发给这个用户的每条绑定。
    pub device_id: Option<String>,
    /// 网关传来的幂等键：同一个键算出同一个测试推送标识。
    pub idempotency_key: String,
    /// 规范化后的 `AdminSendTestPushRequest`，入队适配器据此建信封。
    pub encoded: Vec<u8>,
}
