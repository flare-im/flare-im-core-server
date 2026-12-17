//! 命令侧与查询侧共用的调用者前置条件：谁是「本人」、谁能读成员行里的个人设置、调用者是否是成员。

use flare_im_server_runtime::context::Context;
use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, Result, require_user_id};

use crate::domain::ConversationSummary;
use crate::domain::read_repo::ConversationReadRepository;

/// 用户级通知设置的主人：调用者本人。没有用户、或用户带首尾空白都拒绝，不替调用方猜。
pub(crate) fn settings_owner(ctx: &Context) -> Result<&str> {
    match ctx.user_id() {
        Some(user_id) if !user_id.trim().is_empty() && user_id.trim() == user_id => Ok(user_id),
        _ => Err(
            ErrorBuilder::new(ErrorCode::AuthenticationRequired, "user_id is required")
                .build_error(),
        ),
    }
}

/// 服务与系统调用（扇出、离线推送、插件资源桥、开放平台）。
pub(crate) fn internal_reader(ctx: &Context) -> bool {
    ctx.actor().is_some_and(|actor| {
        matches!(
            actor.actor_type,
            flare_im_server_runtime::context::ActorType::Service
                | flare_im_server_runtime::context::ActorType::System
        )
    })
}

/// 面向成员读取里的「本人」：用户态调用者本人；服务与系统调用没有本人，读到的成员行一律不带
/// 个人设置。
pub(crate) fn member_read_viewer(ctx: &Context) -> Option<&str> {
    if internal_reader(ctx) {
        return None;
    }
    ctx.user_id().filter(|user_id| !user_id.trim().is_empty())
}

/// 会话摘要的成员预览也是给本人看的成员行：别人的个人设置不带出去。
pub(crate) fn keep_viewer_settings_in_previews(
    ctx: &Context,
    summaries: &mut [ConversationSummary],
) {
    let viewer = member_read_viewer(ctx);
    for summary in summaries {
        crate::domain::keep_personal_settings_of(&mut summary.member_preview, viewer);
    }
}

/// The caller (the context's user) must be a member of `conversation_id` (not left; hiding the
/// conversation does not matter); otherwise the conversation is answered as not found, the
/// same as one that does not exist.
pub(crate) async fn require_member_caller<CR: ConversationReadRepository>(
    conversation_repo: &CR,
    ctx: &Context,
    conversation_id: &str,
) -> Result<String> {
    let caller = require_user_id(ctx)?;
    let seated = conversation_repo
        .find_conversation_members(ctx, conversation_id, std::slice::from_ref(&caller))
        .await?;
    if !seated.iter().any(|member| member.user_id == caller) {
        return Err(
            ErrorBuilder::new(ErrorCode::MessageNotFound, "conversation not found").build_error(),
        );
    }
    Ok(caller)
}
