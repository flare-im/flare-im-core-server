//! 成员管理命令。

use crate::domain::model::ConversationParticipant;

/// 管理参与者命令
#[derive(Debug, Clone)]
pub struct ManageParticipantsCommand {
    pub conversation_id: String,
    pub to_add: Vec<ConversationParticipant>,
    pub to_remove: Vec<String>,
    pub role_updates: Vec<(String, Vec<String>)>,
}
