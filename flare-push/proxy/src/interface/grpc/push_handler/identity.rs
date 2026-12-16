//! 入口身份：已验证的调用主体、应用与各接口允许的工作负载。

use flare_im_core_contracts::Ctx;
use flare_im_core_contracts::service_names::{ACCESS_GATEWAY, SIGNALING_ONLINE};
use flare_im_server_runtime::auth::{SignedActorType, SignedContextClaims};
use flare_im_server_runtime::grpc::middleware::signed_context::VerifiedContext;
use flare_im_server_runtime::require_ctx_from_request;
use tonic::{Request, Status};

use crate::interface::grpc::convert::require_non_empty;

pub(super) fn require_app_id(
    ctx: &flare_im_server_runtime::context::Ctx,
) -> Result<String, Status> {
    ctx.app_id()
        .filter(|app_id| {
            flare_im_core_contracts::domain::app::is_valid_app_id(app_id)
                && flare_im_core_contracts::app::normalize_app_id(app_id) == *app_id
        })
        .map(ToString::to_string)
        .ok_or_else(|| Status::permission_denied("canonical signed app_id is required"))
}

pub(super) fn require_verified_actor<T>(
    request: &Request<T>,
    expected: SignedActorType,
) -> Result<Ctx, Status> {
    let ctx = require_ctx_from_request(request)?;
    let claims = ctx
        .get_data::<VerifiedContext>()
        .and_then(|marker| marker.claims())
        .ok_or_else(|| Status::unauthenticated("signed Push Proxy identity required"))?;
    validate_actor_claims(claims, expected)?;
    Ok(ctx)
}

pub(super) fn validate_actor_claims(
    claims: &SignedContextClaims,
    expected: SignedActorType,
) -> Result<(), Status> {
    if claims.actor_type != expected
        || !flare_im_core_contracts::domain::app::is_valid_app_id(&claims.app_id)
        || flare_im_core_contracts::app::normalize_app_id(&claims.app_id) != claims.app_id
    {
        return Err(Status::permission_denied(
            "Push Proxy actor or app not permitted",
        ));
    }
    Ok(())
}

/// 可以上报设备交接的内部工作负载：接入网关（客户端托管、送达确认超时、链路断开）与
/// Online（清扫失联网关）。
pub(super) const HANDOFF_REPORTERS: [&str; 2] = [ACCESS_GATEWAY, SIGNALING_ONLINE];

/// 调用方必须是 [`HANDOFF_REPORTERS`] 之一的已验证服务身份；返回它签名里的应用。
pub(super) fn require_handoff_reporter(ctx: &Ctx) -> Result<String, Status> {
    let claims = ctx
        .get_data::<VerifiedContext>()
        .and_then(|marker| marker.claims())
        .ok_or_else(|| Status::permission_denied("device handoff reporter identity required"))?;
    validate_handoff_reporter(claims)?;
    Ok(claims.app_id.clone())
}

pub(super) fn validate_handoff_reporter(claims: &SignedContextClaims) -> Result<(), Status> {
    if claims.actor_type != SignedActorType::Service
        || !HANDOFF_REPORTERS.contains(&claims.actor_id.as_str())
    {
        return Err(Status::permission_denied(
            "device handoff reporter not permitted",
        ));
    }
    Ok(())
}

/// 调用方必须是 Online 的已验证服务身份；返回它签名里的应用。接入网关不在其中：
/// 决定一台设备该不该再收推送的是会话与身份的状态，那是 Online 的事。
pub(super) fn require_binding_revoker(ctx: &Ctx) -> Result<String, Status> {
    let claims = ctx
        .get_data::<VerifiedContext>()
        .and_then(|marker| marker.claims())
        .ok_or_else(|| Status::permission_denied("binding revoker identity required"))?;
    validate_binding_revoker(claims)?;
    Ok(claims.app_id.clone())
}

pub(super) fn validate_binding_revoker(claims: &SignedContextClaims) -> Result<(), Status> {
    if claims.actor_type != SignedActorType::Service || claims.actor_id != SIGNALING_ONLINE {
        return Err(Status::permission_denied("binding revoker not permitted"));
    }
    Ok(())
}

pub(super) fn validate_registration_owner(
    ctx: &flare_im_server_runtime::context::Ctx,
    request_user_id: &str,
) -> Result<(), Status> {
    require_non_empty(request_user_id, "user_id")?;
    let authenticated_user_id = ctx
        .user_id()
        .ok_or_else(|| Status::unauthenticated("authenticated user_id is required"))?;
    if authenticated_user_id != request_user_id.trim() {
        return Err(Status::permission_denied(
            "device push token user_id must match authenticated user",
        ));
    }
    Ok(())
}

/// 已验证用户上下文里的身份会话 ID，登记绑定时记下，身份会话被吊销时按它吊销；没有时为空。
/// 只取签名里的值，不看请求体。身份会话 ID 是 UUID：接入网关建连也按这条拒收。
pub(super) fn verified_identity_session(ctx: &Ctx) -> Result<String, Status> {
    match ctx
        .get_data::<VerifiedContext>()
        .and_then(|marker| marker.claims())
    {
        Some(claims) => identity_session_of(claims),
        None => Ok(String::new()),
    }
}

/// 记下 UUID 的规范写法，吊销时按同一写法比对。
pub(super) fn identity_session_of(claims: &SignedContextClaims) -> Result<String, Status> {
    match claims.session_id.as_deref().map(uuid::Uuid::parse_str) {
        None => Ok(String::new()),
        Some(Ok(sid)) => Ok(sid.to_string()),
        Some(Err(_)) => Err(Status::permission_denied(
            "invalid authenticated identity session",
        )),
    }
}

/// 网关代用户吊销推送绑定：只有接入 API 网关的服务凭据可以。
pub(super) fn require_gateway_revoker(ctx: &Ctx) -> Result<(), Status> {
    let claims = ctx
        .get_data::<VerifiedContext>()
        .and_then(|marker| marker.claims())
        .ok_or_else(|| Status::permission_denied("gateway revoke capability required"))?;
    if claims.credential_id.as_deref() != Some("api-gateway") {
        return Err(Status::permission_denied(
            "gateway revoke capability required",
        ));
    }
    Ok(())
}
