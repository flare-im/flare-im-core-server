//! 各同步入口共用的前置条件。

use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, FlareError};

/// 同步 RPC 公共参数校验（尽早失败，减少下游无效负载）。
pub fn require_nonempty_conversation_id(conversation_id: &str) -> Result<(), FlareError> {
    if conversation_id.trim().is_empty() {
        return Err(
            ErrorBuilder::new(ErrorCode::InvalidParameter, "conversation_id 不能为空")
                .param("field", "conversation_id")
                .build_error(),
        );
    }
    Ok(())
}

pub fn require_same_user(
    authenticated_user_id: &str,
    claimed_user_id: &str,
) -> Result<(), FlareError> {
    if authenticated_user_id != claimed_user_id {
        return Err(
            ErrorBuilder::new(ErrorCode::PermissionDenied, "禁止访问其他用户的同步游标")
                .param("authenticated_user_id", authenticated_user_id.to_string())
                .param("claimed_user_id", claimed_user_id.to_string())
                .build_error(),
        );
    }
    Ok(())
}
