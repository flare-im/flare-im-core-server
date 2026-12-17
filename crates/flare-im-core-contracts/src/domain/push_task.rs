//! 推送任务：push-server 产出、push-worker 消费的一条推送。线上形状是 `PushTaskEnvelope`，
//! 编解码只在 `crate::event::push_task_codec`。

use std::collections::HashMap;

wire_enum! {
    /// 一条推送对接收者的提示等级。
    AlertClass {
        Unspecified = 0,
        /// 不提示、不计数：已读回执、输入中、表情回应、编辑。
        None = 1,
        /// 更新通知内容与角标，不响铃。
        Silent = 2,
        Normal = 3,
        /// 点名到接收者，或 @所有人。
        Mention = 4,
        /// 绕过免打扰与预算，受发送方配额限制。
        Urgent = 5,
    }
}

wire_enum! {
    /// 离线任务在设备上的处置。
    PushDisposition {
        Unspecified = 0,
        Loud = 1,
        Quiet = 2,
        Clear = 3,
        BadgeOnly = 4,
        RecallReplace = 5,
        Digest = 6,
    }
}

wire_enum! {
    /// `push_payload` 里装的是什么。
    PushTaskPayloadKind {
        Unspecified = 0,
        Message = 1,
        Event = 2,
        Notification = 3,
        Ack = 4,
        Custom = 5,
        /// 只走在线：网关的能力包，从不建离线任务。
        Capability = 6,
    }
}

wire_enum! {
    /// 接收者的通知预览设置，worker 据此决定文案露出多少。
    NotificationPreview {
        /// 按完整预览处理。
        Unspecified = 0,
        Full = 1,
        SenderOnly = 2,
        Hidden = 3,
    }
}

/// 一条推送任务。在线任务（按会话或按用户广播）只填前九个字段，离线任务按设备发。
#[derive(Clone, Debug, Default, PartialEq)]
pub struct PushTask {
    pub user_id: String,
    pub message_id: String,
    pub conversation_id: String,
    pub app_id: String,
    pub priority: i32,
    pub expire_at: Option<i64>,
    /// 已编码的网关请求，按 `payload_kind` 解读。
    pub push_payload: Vec<u8>,
    pub headers: HashMap<String, String>,
    pub payload_kind: PushTaskPayloadKind,
    pub device_id: String,
    pub collapse_key: String,
    pub thread_key: String,
    pub disposition: PushDisposition,
    pub alert_class: AlertClass,
    /// 这条通知代表的未读条数；0 与 1 都表示单条。
    pub count: u32,
    /// 角标绝对值；缺省表示不改角标。
    pub badge: Option<u32>,
    /// 所代表的最新消息的会话 seq；端上只接受更大的值。
    pub conversation_seq: u64,
    /// 稳定的幂等键，同时作为 broker 的消息标识。
    pub idempotency_key: String,
    pub preview: NotificationPreview,
    /// 该用户允许的提醒效果。无用户偏好的任务不填，静默处置始终优先。
    pub sound: Option<bool>,
    pub vibration: Option<bool>,
    /// 摘要通知代表的会话数（处置为 `Digest` 时）。
    pub digest_conversations: u32,
}

/// 员工测试推送在 Push Proxy 提交的 SYSTEM 信封上的 `system_type`。
pub const TEST_PUSH_SYSTEM_TYPE: &str = "flare.push.test";

/// push-server 给测试推送规划出的每条任务都带这个头：push-worker 据此用固定文案、不记用量、
/// 不进摘要合并。
pub const TEST_TASK_HEADER: &str = "x-flare-push-test";

impl PushTask {
    /// 这条任务是不是员工测试推送。
    pub fn is_test(&self) -> bool {
        self.headers.contains_key(TEST_TASK_HEADER)
    }
}
