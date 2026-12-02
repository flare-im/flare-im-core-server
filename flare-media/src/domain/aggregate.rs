//! 媒资的无 IO 规则：租户与属主身份判定。

use flare_im_server_runtime::context::{ActorType, Context};
use flare_im_server_runtime::error::{ErrorCode, Result};

pub(crate) fn staff_actor(ctx: &Context, permission: &str) -> Result<String> {
    flare_im_server_runtime::require_staff_permission(ctx, permission).map_err(|_| {
        flare_im_server_runtime::flare_err!(
            ErrorCode::PermissionDenied,
            "media Staff permission required"
        )
    })?;
    let actor = ctx
        .actor()
        .filter(|actor| actor.actor_type == ActorType::Staff)
        .ok_or_else(|| {
            flare_im_server_runtime::flare_err!(
                ErrorCode::PermissionDenied,
                "authenticated Staff required"
            )
        })?;
    Ok(actor.actor_id.to_string())
}

pub(crate) fn require_tenant(ctx: &Context) -> Result<&str> {
    let tenant = ctx.tenant_id().ok_or_else(|| {
        flare_im_server_runtime::flare_err!(
            ErrorCode::PermissionDenied,
            "media tenant context is required"
        )
    })?;
    validate_tenant(tenant)
}

pub(crate) fn validate_tenant(tenant: &str) -> Result<&str> {
    if tenant.is_empty() || tenant.trim() != tenant || tenant == "*" {
        return Err(flare_im_server_runtime::flare_err!(
            ErrorCode::PermissionDenied,
            "a concrete media tenant is required"
        ));
    }
    Ok(tenant)
}

/// 可以当作媒资属主的身份：签名上下文里 `actor_type=User` 的 IM 用户，且 `user_id` 就是签名的
/// `actor_id`。签名层也给 TenantAdmin 填 `user_id`（员工 id），员工、服务与系统主体的数字 id
/// 和 IM 用户号段可能重叠，所以只看 `user_id` 会让员工凭同号冒充用户属主。
pub(crate) fn authenticated_user(ctx: &Context) -> Option<&str> {
    let actor = ctx
        .actor()
        .filter(|actor| actor.actor_type == ActorType::User)?;
    ctx.user_id()
        .filter(|user| !user.is_empty() && *user == &*actor.actor_id)
}

pub(crate) fn require_owner(ctx: &Context) -> Result<&str> {
    authenticated_user(ctx).ok_or_else(|| {
        flare_im_server_runtime::flare_err!(
            ErrorCode::PermissionDenied,
            "authenticated media owner is required"
        )
    })
}
