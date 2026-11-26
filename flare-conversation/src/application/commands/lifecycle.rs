//! 会话生命周期命令：创建、更新、删除、清除历史、强制同步。

use std::collections::HashMap;

use crate::domain::model::{
    ConversationLifecycleState, ConversationParticipant, ConversationType, ConversationVisibility,
};

/// 创建会话命令
#[derive(Debug, Clone)]
pub struct CreateConversationCommand {
    pub conversation_type: ConversationType,
    pub business_type: String,
    pub participants: Vec<ConversationParticipant>,
    pub attributes: HashMap<String, String>,
    pub visibility: ConversationVisibility,
    /// 落库：单聊由领域强制清空；非单聊写入 conversations.channel_id
    pub channel_id: String,
}

/// 更新会话命令
#[derive(Debug, Clone)]
pub struct UpdateConversationCommand {
    pub conversation_id: String,
    pub display_name: Option<String>,
    pub attributes: Option<HashMap<String, String>>,
    pub visibility: Option<ConversationVisibility>,
    pub lifecycle_state: Option<ConversationLifecycleState>,
}

/// 删除会话命令
#[derive(Debug, Clone)]
pub struct DeleteConversationCommand {
    pub conversation_id: String,
    pub hard_delete: bool,
}

/// 清除会话早于某服务端时刻的历史命令
#[derive(Debug, Clone)]
pub struct PurgeConversationHistoryCommand {
    pub conversation_id: String,
    /// 服务端时间（Unix 毫秒）：只删除时间严格早于它的消息与事件；
    /// 有纪元围栏时只作用于没有纪元属性的消息，可以为 0
    pub before_ms: i64,
    /// 纪元属性名（消息 attributes 的键）；只与 `before_epoch > 0` 一起出现
    pub epoch_attribute: String,
    /// 纪元围栏：带纪元属性的消息只在纪元严格小于它时删除；0 = 不按纪元
    pub before_epoch: i64,
}

/// 强制会话同步命令
#[derive(Debug, Clone)]
pub struct ForceConversationSyncCommand {
    pub conversation_ids: Vec<String>,
    pub reason: Option<String>,
}
