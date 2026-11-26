//! 会话用例处理器：命令侧 `command`，查询侧 `query`（含管理检索 `query::admin`）。

use flare_server_core::context::Context;
use flare_server_core::error::{ErrorBuilder, ErrorCode, Result};

mod command;
mod query;

pub use command::ConversationCommandHandler;
pub use query::{ConversationAdminQueryHandler, ConversationQueryHandler};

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
