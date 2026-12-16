//! 消息发送相关命令：`SendMessage`、批量发送、系统消息、临时消息等。

use flare_im_core_protocol::common::Message;

use crate::domain::aggregate::SendAckDurability;

/// 发送消息命令（包含消息类别判断和路由逻辑）
/// 请求/应用信息通过调用链的 Context 传递，不在此结构体中承载。
#[derive(Debug, Clone)]
pub struct SendMessageCommand {
    /// 消息
    pub message: Message,
    /// 会话ID
    pub conversation_id: String,
}

/// 发送消息结果。
///
/// `durability` 明确描述成功 ACK 已跨过的可靠性边界，避免调用方把“已入队”
/// 误解为“已持久化”。
#[derive(Debug, Clone)]
pub struct SendMessageOutcome {
    pub message_id: String,
    pub conversation_seq: u64,
    pub durability: SendAckDurability,
}

/// 存储消息命令（payload 为 common.Message，envelope 在 extra）
#[derive(Debug, Clone)]
pub struct StoreMessageCommand {
    pub request: Message,
}

/// 批量存储消息命令
#[derive(Debug, Clone)]
pub struct BatchStoreMessageCommand {
    pub requests: Vec<Message>,
}

/// 发送系统消息命令
#[derive(Debug, Clone)]
pub struct SendSystemMessageCommand {
    pub conversation_id: String,
    pub message: Message,
    pub system_message_type: String,
}

/// 处理临时消息命令（只推送，不持久化）
#[derive(Debug, Clone)]
pub struct HandleTemporaryMessageCommand {
    /// 消息（proto 类型）
    pub message: Message,
}

/// 可信集成发给用户收件箱的通知：每个收件人一条 Notification 消息。
/// 收件人已去重、校验，`sender_id` 已按调用方身份补齐。
#[derive(Debug, Clone)]
pub struct SendNotificationCommand {
    pub sender_id: String,
    pub user_ids: Vec<String>,
    /// 空表示每条消息各取一个随机 `client_msg_id`。
    pub idempotency_key: String,
    pub notification: flare_im_core_protocol::common::NotificationContent,
    /// 推送文案与点击目标（`payload` 是不透明的 route），原样写进每条收件箱消息。
    pub offline_push_info: Option<flare_im_core_protocol::common::OfflinePushInfo>,
}
