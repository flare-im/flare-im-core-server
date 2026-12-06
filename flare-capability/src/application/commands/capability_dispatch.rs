//! `CapabilityService.Dispatch` 的命令：入口已核对签名身份、规范应用写法与字段格式。

/// 一次能力分发。`payload_json` 原样带进来：先按大小与频率准入，再解析。
#[derive(Debug, Clone)]
pub struct DispatchCapability {
    pub capability_id: String,
    /// 规范写法的应用。
    pub app_id: String,
    pub user_id: Option<String>,
    pub conversation_id: Option<String>,
    pub request_id: Option<String>,
    pub message_id: Option<String>,
    pub payload_json: String,
}
