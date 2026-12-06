//! gRPC 入口：`StorageReaderService`、`StorageMessageLookupService`、`StorageAdminService` 共用一个
//! handler（S2：每个 service 一个文件）。这里只放可信上下文的建立与存储失败到状态码的归类。

mod admin_service;
mod lookup_service;
mod reader_service;

use std::sync::Arc;

use tonic::{Request, Status};

use crate::application::handlers::{MessageExportCommandHandler, MessageStorageQueryHandler};
use crate::domain::read_repo::MessageStorage;
use flare_im_core_service_kit::staff_context::{
    VerifiedStaff, management_app_staff, require_staff,
};
use flare_im_core_service_kit::trusted_integration::TrustedIntegrationPrincipals;
use flare_im_server_runtime::SignedContextVerifier;
use flare_im_server_runtime::context::keys;
use flare_im_server_runtime::extract_ctx_from_request_opt;
use flare_im_server_runtime::{SignedActorType, VerifiedContext};

#[derive(Clone)]
pub struct StorageReaderGrpcHandler<M>
where
    M: MessageStorage + Send + Sync + Clone + 'static,
{
    query_handler: Arc<MessageStorageQueryHandler<M>>,
    command_handler: Arc<MessageExportCommandHandler<M>>,
    /// 管理检索使用 Core 管理网关专用公钥。
    /// 没有配置时管理检索一律 UNAUTHENTICATED。
    staff_verifier: Option<SignedContextVerifier>,
    /// 会话头与内部消息定位共用 Cell 公钥集。
    read_verifier: Option<SignedContextVerifier>,
    /// 部署信任的业务集成服务身份（`FLARE_CORE_TRUSTED_INTEGRATION_PRINCIPALS`），可读会话头。
    trusted_integrations: TrustedIntegrationPrincipals,
}

impl<M> StorageReaderGrpcHandler<M>
where
    M: MessageStorage + Send + Sync + Clone + 'static,
{
    pub fn new(
        query_handler: Arc<MessageStorageQueryHandler<M>>,
        command_handler: Arc<MessageExportCommandHandler<M>>,
        staff_verifier: Option<SignedContextVerifier>,
    ) -> Self {
        Self {
            query_handler,
            command_handler,
            staff_verifier,
            read_verifier: None,
            trusted_integrations: TrustedIntegrationPrincipals::default(),
        }
    }

    /// Cell 读验签器与会话头读信任的业务集成名单。
    pub fn with_head_readers(
        mut self,
        verifier: Option<SignedContextVerifier>,
        trusted_integrations: TrustedIntegrationPrincipals,
    ) -> Self {
        self.read_verifier = verifier;
        self.trusted_integrations = trusted_integrations;
        self
    }

    /// `GetConversationMessageHead` 的上下文：必须带验过签的 `x-flare-ctx`，应用只取签名里的。
    /// 放行签名的用户（同步编排代用户读）、Core 自己的服务读者（[`SERVICE_READERS`]）
    /// 和部署信任的业务集成服务；其余身份、未签名或验签失败一律拒绝，调用方自报的
    /// `x-app-id` 不起作用。
    fn head_read_ctx<T>(
        &self,
        request: &Request<T>,
    ) -> Result<flare_im_server_runtime::context::Ctx, Status> {
        let verifier = self
            .read_verifier
            .as_ref()
            .ok_or_else(|| Status::unauthenticated("signed context verifier not configured"))?;
        let ctx =
            flare_im_server_runtime::grpc::middleware::signed_context::verify_signed_context_metadata(
                request.metadata(),
                verifier,
            )?;
        let claims = ctx
            .get_data::<VerifiedContext>()
            .and_then(VerifiedContext::claims)
            .ok_or_else(|| Status::unauthenticated("signed context required"))?;
        if claims.app_id.trim().is_empty() {
            return Err(Status::permission_denied("signed context names no app"));
        }
        let admitted = match claims.actor_type {
            SignedActorType::User => true,
            SignedActorType::Service => {
                SERVICE_READERS.contains(&claims.actor_id.as_str())
                    || self.trusted_integrations.contains(&claims.actor_id)
            }
            _ => false,
        };
        if !admitted {
            return Err(Status::permission_denied(
                "actor may not read conversation heads",
            ));
        }
        Ok(ctx)
    }

    /// The verified context the read boundary attached, for the other read RPCs. A read that did not
    /// pass the boundary is refused (no fallback to a root or metadata context); a signed `Service`
    /// must be a Core reader ([`SERVICE_READERS`]) or a trusted business integration.
    fn signed_read_ctx<T>(
        &self,
        request: &Request<T>,
    ) -> Result<flare_im_server_runtime::context::Ctx, Status> {
        let ctx = extract_ctx_from_request_opt(request)
            .filter(|ctx| ctx.get_data::<VerifiedContext>().is_some())
            .ok_or_else(|| Status::unauthenticated("signed context required"))?;
        let service = ctx
            .get_data::<VerifiedContext>()
            .and_then(VerifiedContext::claims)
            .filter(|claims| claims.actor_type == SignedActorType::Service)
            .map(|claims| claims.actor_id.clone());
        if let Some(actor) = service
            && !SERVICE_READERS.contains(&actor.as_str())
            && !self.trusted_integrations.contains(&actor)
        {
            return Err(Status::permission_denied("service may not read messages"));
        }
        Ok(ctx)
    }

    /// 管理检索（search、get、事件链、写入台账要求 `core:messages:read`，导出要求
    /// `core:messages:export`，只供 admin-gateway）的上下文：验过 admin-gateway 原样转发的 Staff
    /// `x-flare-ctx` 后，应用与操作人只取自签名，与其他 Core 服务的 admin 读一致。未签名的
    /// `x-app-id`、`x-user-id` 等元数据一概不认。
    fn admin_ctx<T>(
        &self,
        request: &Request<T>,
        permission: &str,
    ) -> Result<flare_im_server_runtime::context::Ctx, Status> {
        let already_verified = request
            .extensions()
            .get::<flare_im_server_runtime::context::Ctx>()
            .and_then(|ctx| ctx.get_data::<VerifiedContext>())
            .and_then(VerifiedContext::claims)
            .is_some();
        let staff = if already_verified {
            management_app_staff(request, permission)?
        } else {
            // The internal message lookup verifies its directly signed caller.
            let verifier = self
                .staff_verifier
                .as_ref()
                .ok_or_else(|| Status::unauthenticated("staff context verifier not configured"))?;
            require_staff(request, verifier, permission)?
        };
        Ok(admin_context(request.metadata(), &staff))
    }

    /// `GetMessage` for a message operation check: the Orchestrator reads the target of a
    /// recall, edit or delete as itself (a Cell-signed `Service` actor named
    /// [`MESSAGE_OPERATION_READERS`]) before it sequences the event. The app is the signed one;
    /// nothing else in the request names an identity. `None` when the call carries no such
    /// context (the Staff path then decides).
    fn message_operation_ctx<T>(
        &self,
        request: &Request<T>,
    ) -> Result<Option<flare_im_server_runtime::context::Ctx>, Status> {
        let Some(verifier) = self.read_verifier.as_ref() else {
            return Ok(None);
        };
        if request
            .metadata()
            .get(flare_im_server_runtime::grpc::middleware::SIGNED_CONTEXT_HEADER)
            .is_none()
        {
            return Ok(None);
        }
        let ctx =
            flare_im_server_runtime::grpc::middleware::signed_context::verify_signed_context_metadata(
                request.metadata(),
                verifier,
            )?;
        let admitted = ctx
            .get_data::<VerifiedContext>()
            .and_then(VerifiedContext::claims)
            .is_some_and(|claims| {
                claims.actor_type == SignedActorType::Service
                    && MESSAGE_OPERATION_READERS.contains(&claims.actor_id.as_str())
                    && !claims.app_id.trim().is_empty()
            });
        Ok(admitted.then_some(ctx))
    }
}

/// Services that read a message by id to authorize an operation on it (see
/// [`StorageReaderGrpcHandler::message_operation_ctx`]).
pub const MESSAGE_OPERATION_READERS: [&str; 1] =
    [flare_im_core_contracts::service_names::ORCHESTRATOR];

/// Core services that read Storage Reader as themselves: the seq floor of message ingest and the
/// orchestrator, the orchestrator's operation checks, and Push Server's message lookups. Business
/// integrations are admitted by deployment configuration instead
/// (`FLARE_CORE_TRUSTED_INTEGRATION_PRINCIPALS`).
pub const SERVICE_READERS: [&str; 3] = [
    flare_im_core_contracts::service_names::MESSAGE_INGEST,
    flare_im_core_contracts::service_names::ORCHESTRATOR,
    flare_im_core_contracts::service_names::PUSH_SERVER,
];

/// 请求号与追踪号的长度上限：更长的值不用（请求号另生成），只为关联日志，不是身份。
const MAX_CORRELATION_ID_BYTES: usize = 128;

/// 由已验证的 Staff 上下文建上下文：应用与操作人来自签名；请求号与追踪号先取签名里的，再取
/// 元数据（导出任务按请求号去重，都没有时新生成一个）。
fn admin_context(
    metadata: &tonic::metadata::MetadataMap,
    staff: &VerifiedStaff,
) -> flare_im_server_runtime::context::Ctx {
    let correlation = |key: &str| {
        metadata
            .get(key)
            .and_then(|value| value.to_str().ok())
            .map(str::trim)
            .filter(|value| !value.is_empty() && value.len() <= MAX_CORRELATION_ID_BYTES)
            .map(str::to_string)
    };
    let request_id = Some(staff.request_id.clone())
        .filter(|id| !id.is_empty())
        .or_else(|| correlation(keys::REQUEST_ID))
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
    let ctx = flare_im_server_runtime::context::Context::with_request_id(request_id)
        .with_app_id(&staff.app_id)
        .with_user_id(&staff.actor_id);
    Arc::new(
        match staff
            .trace_id
            .clone()
            .or_else(|| correlation(keys::TRACE_ID))
        {
            Some(trace_id) => ctx.with_trace_id(trace_id),
            None => ctx,
        },
    )
}

/// 按 seq 读与批量窗口里请求体的 `user_id` 是可见性下限（入群前的、为自己删除的消息不返回），
/// 不是谁在读。调用方是验过签的 User 时它只能是签名用户本人：填了别人回 PERMISSION_DENIED（以前
/// 同应用内可以指名他人、按别人的下限读），留空按签名用户补上（留空等于不加下限）。Service、
/// AppAdmin 签名的调用（替用户读的服务）与读接口边界放行的未签名调用仍按请求体。
fn bound_read_user(
    ctx: &flare_im_server_runtime::context::Ctx,
    requested: String,
) -> Result<Option<String>, Status> {
    let signed_user = ctx
        .get_data::<VerifiedContext>()
        .and_then(VerifiedContext::claims)
        .filter(|claims| claims.actor_type == SignedActorType::User)
        .map(|claims| claims.actor_id.as_str());
    match signed_user {
        None => Ok((!requested.is_empty()).then_some(requested)),
        Some(user) if requested.is_empty() || requested == user => Ok(Some(user.to_string())),
        Some(_) => Err(Status::permission_denied(
            "user_id does not match the signed user",
        )),
    }
}

/// 失败的是哪一类读：按 id 取一条消息（或某条消息的事件、编辑历史、已读、标记、反应）时，
/// 「不存在」是对调用方有意义的答复；列表、检索、窗口、导出、账本、会话事件与会话头没有
/// 「不存在」——没有数据就是空结果，存储层在这些读上报不存在只能是内部不一致。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StorageRead {
    Lookup,
    Listing,
}

/// 存储失败 → gRPC 状态，只按错误码分类：数据库或缓存连不上回可重试的 UNAVAILABLE，超时回
/// DEADLINE_EXCEEDED，参数错误、无权限、不支持各回对应的码；不存在在按 id 取一条时回
/// NOT_FOUND，在列表类读上是 INTERNAL（见 [`StorageRead`]）；其余（数据库错误、解码失败、未分类的
/// 系统错误）是 INTERNAL。状态里只有固定说明：错误的原因、details 与系统错误的文本里可能有数据库
/// 报文、SQL 片段或请求里的取值，只进调用处的错误日志。
fn storage_failure(err: &flare_im_server_runtime::error::FlareError, read: StorageRead) -> Status {
    use flare_im_server_runtime::error::ErrorCode;
    match err.code() {
        Some(
            ErrorCode::ServiceUnavailable
            | ErrorCode::NetworkError
            | ErrorCode::NetworkUnreachable
            | ErrorCode::NetworkConnectionLost
            | ErrorCode::ConnectionFailed
            | ErrorCode::ConnectionRefused
            | ErrorCode::ConnectionClosed
            | ErrorCode::NotConnected,
        ) => Status::unavailable("message storage is temporarily unavailable"),
        Some(
            ErrorCode::OperationTimeout | ErrorCode::NetworkTimeout | ErrorCode::ConnectionTimeout,
        ) => Status::deadline_exceeded("message storage did not answer in time"),
        Some(ErrorCode::InvalidParameter | ErrorCode::BadRequest) => {
            Status::invalid_argument("message storage refused the request arguments")
        }
        Some(ErrorCode::MessageNotFound | ErrorCode::UserNotFound)
            if read == StorageRead::Lookup =>
        {
            Status::not_found("not found in message storage")
        }
        Some(ErrorCode::PermissionDenied) => {
            Status::permission_denied("message storage refused the app scope")
        }
        Some(ErrorCode::OperationNotSupported) => {
            Status::unimplemented("not supported by this message storage backend")
        }
        _ => Status::internal("message storage failed"),
    }
}

#[cfg(test)]
mod tests;
