//! 会话命令 DTO，按用例组分文件。

mod lifecycle;
mod participants;
mod presence;
mod read_state;
mod settings;

pub use lifecycle::{
    CreateConversationCommand, DeleteConversationCommand, EnsureConversationCommand,
    ForceConversationSyncCommand, PurgeConversationHistoryCommand, UpdateConversationCommand,
};
pub use participants::ManageParticipantsCommand;
pub use presence::UpdatePresenceCommand;
pub use read_state::{MarkConversationAsReadCommand, UpdateCursorCommand};
pub use settings::{UpdateConversationUserSettingsCommand, UpdateUserNotificationSettingsCommand};
