//! 会话查询 DTO，按用例组分文件。

mod conversations;
mod messages;
mod notification_settings;
mod participants;
mod read_receipts;

pub use conversations::{
    ConversationBootstrapOutput, ConversationBootstrapQuery, GetConversationDetailQuery,
    ListConversationsQuery, ListRecentUnreadConversationsQuery, MAX_RECENT_UNREAD_CONVERSATIONS,
    SearchConversationsQuery,
};
pub use messages::SyncMessagesQuery;
pub use notification_settings::{
    BatchGetUserNotificationSettingsQuery, ListNotificationSubscribersQuery,
};
pub use participants::{
    FindConversationMembersQuery, ListConversationParticipantsQuery, MAX_PARTICIPANT_LOOKUP_IDS,
};
pub use read_receipts::{GetMessageReadSummariesQuery, ListMessageReadersQuery};
