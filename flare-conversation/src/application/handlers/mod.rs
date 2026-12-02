//! 会话用例处理器：命令侧 `command`，查询侧 `query`（含管理检索 `query::admin`）。

mod command;
mod query;

pub use command::ConversationCommandHandler;
pub use query::{ConversationAdminQueryHandler, ConversationQueryHandler};

use crate::domain::ports::{MessageProvider, PresenceRepository};
use crate::domain::read_repo::{
    ConversationReadRepository, ConversationRosterOwnerRepository,
    NotificationSettingsReadRepository,
};
use crate::domain::write_repo::{ConversationWriteRepository, NotificationSettingsWriteRepository};

/// The adapters a conversation process is assembled from: the conversation store, presence and
/// the message source. Any `(store, presence, messages)` tuple of implementations is one; the
/// interface is written against this, bootstrap picks the production tuple.
pub trait ConversationAdapters: Send + Sync + 'static {
    type Conversations: ConversationWriteRepository
        + ConversationReadRepository
        + NotificationSettingsWriteRepository
        + NotificationSettingsReadRepository
        + ConversationRosterOwnerRepository
        + 'static;
    type Presence: PresenceRepository + 'static;
    type Messages: MessageProvider + 'static;
}

impl<CR, PR, MP> ConversationAdapters for (CR, PR, MP)
where
    CR: ConversationWriteRepository
        + ConversationReadRepository
        + NotificationSettingsWriteRepository
        + NotificationSettingsReadRepository
        + ConversationRosterOwnerRepository
        + 'static,
    PR: PresenceRepository + 'static,
    MP: MessageProvider + 'static,
{
    type Conversations = CR;
    type Presence = PR;
    type Messages = MP;
}

/// The command handler over `A`'s adapters.
pub type ConversationCommandHandlerOf<A> = ConversationCommandHandler<
    <A as ConversationAdapters>::Conversations,
    <A as ConversationAdapters>::Presence,
>;
/// The query handler over `A`'s adapters.
pub type ConversationQueryHandlerOf<A> = ConversationQueryHandler<
    <A as ConversationAdapters>::Conversations,
    <A as ConversationAdapters>::Presence,
    <A as ConversationAdapters>::Messages,
>;
