//! 会话用例处理器：命令侧 `command`，查询侧 `query`（含管理检索 `query::admin`）。

use flare_im_server_runtime::context::Context;
use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, Result};

mod command;
mod query;

pub use command::ConversationCommandHandler;
pub use query::{ConversationAdminQueryHandler, ConversationQueryHandler};

use crate::domain::repository::{
    ConversationRepository, ConversationRosterOwnerRepository, MessageProvider,
    NotificationSettingsRepository, PresenceRepository,
};

/// The adapters a conversation process is assembled from: the conversation store, presence and
/// the message source. Any `(store, presence, messages)` tuple of implementations is one; the
/// interface is written against this, bootstrap picks the production tuple.
pub trait ConversationAdapters: Send + Sync + 'static {
    type Conversations: ConversationRepository
        + NotificationSettingsRepository
        + ConversationRosterOwnerRepository
        + 'static;
    type Presence: PresenceRepository + 'static;
    type Messages: MessageProvider + 'static;
}

impl<CR, PR, MP> ConversationAdapters for (CR, PR, MP)
where
    CR: ConversationRepository
        + NotificationSettingsRepository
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
    <A as ConversationAdapters>::Messages,
>;
/// The query handler over `A`'s adapters.
pub type ConversationQueryHandlerOf<A> = ConversationQueryHandler<
    <A as ConversationAdapters>::Conversations,
    <A as ConversationAdapters>::Presence,
    <A as ConversationAdapters>::Messages,
>;

/// 用户级通知设置的主人：调用者本人。没有用户、或用户带首尾空白都拒绝，不替调用方猜。
fn settings_owner(ctx: &Context) -> Result<&str> {
    match ctx.user_id() {
        Some(user_id) if !user_id.trim().is_empty() && user_id.trim() == user_id => Ok(user_id),
        _ => Err(
            ErrorBuilder::new(ErrorCode::AuthenticationRequired, "user_id is required")
                .build_error(),
        ),
    }
}
