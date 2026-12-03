use std::sync::Arc;

use chrono::{TimeZone, Utc};
use flare_grpc_proto::storage::storage_message_lookup_service_server::StorageMessageLookupService;
use flare_grpc_proto::storage::storage_reader_service_server::StorageReaderService;
use flare_grpc_proto::storage::*;
use sha2::{Digest, Sha256};
use tonic::{Request, Response, Status};
use tracing::error;

use crate::application::handlers::MessageStorageQueryHandler;
use crate::application::queries::{
    GetMessageQuery, ListMessageTagsQuery, QueryConversationEventsQuery, QueryMessagesBySeqQuery,
    QueryMessagesQuery, SearchMessagesQuery,
};
use crate::domain::aggregate::{
    EventType, ExportFilter, MessageExportTaskDraft,
    MessageWriteLedgerEntry as DomainMessageWriteLedgerEntry, MessageWriteLedgerQuery,
};
use crate::domain::read_repo::MessageStorage;
use crate::infrastructure::mapping::proto::{
    datetime_to_timestamp, edit_history_entry_to_proto, event_to_proto_or_default,
    event_type_from_proto_i32, filter_expression_from_proto, mark_entry_to_proto,
    message_into_proto, message_to_proto, reaction_item_to_proto, read_list_entry_to_proto,
};
use flare_im_core_contracts::seq::extract_seq_from_message;
use flare_im_core_service_kit::audit_effects::durable::StaffAudit;
use flare_im_core_service_kit::discovery::GrpcChannelResolver;
use flare_im_core_service_kit::roster_policy::{check_channels, trusted_internal_reader};
use flare_im_core_service_kit::staff_context::{VerifiedStaff, require_staff};
use flare_im_core_service_kit::trusted_integration::TrustedIntegrationPrincipals;
use flare_im_server_runtime::SignedContextVerifier;
use flare_im_server_runtime::auth::core_admin::permission::{MESSAGES_EXPORT, MESSAGES_READ};
use flare_im_server_runtime::context::keys;
use flare_im_server_runtime::extract_ctx_from_request_opt;
use flare_im_server_runtime::{SignedActorType, VerifiedContext};

#[derive(Clone)]
pub struct StorageReaderGrpcHandler<M>
where
    M: MessageStorage + Send + Sync + Clone + 'static,
{
    query_handler: Arc<MessageStorageQueryHandler<M>>,
    /// 验 admin-gateway 原样转发的 Staff `x-flare-ctx`（Cell 公钥集，Staff 钉死 `kid=gateway`）。
    /// 没有配置时管理检索一律 UNAUTHENTICATED。
    staff_verifier: Option<SignedContextVerifier>,
    /// 验会话头读的 `x-flare-ctx`（Cell 公钥集）。没有配置时会话头读一律 UNAUTHENTICATED。
    head_verifier: Option<SignedContextVerifier>,
    /// 部署信任的业务集成服务身份（`FLARE_CORE_TRUSTED_INTEGRATION_PRINCIPALS`），可读会话头。
    trusted_integrations: TrustedIntegrationPrincipals,
    roster_policy_endpoint: Option<String>,
    /// 进程级 gRPC 通道解析器（连名册策略服务）。
    channels: Arc<GrpcChannelResolver>,
}

impl<M> StorageReaderGrpcHandler<M>
where
    M: MessageStorage + Send + Sync + Clone + 'static,
{
    pub async fn new(
        query_handler: Arc<MessageStorageQueryHandler<M>>,
        staff_verifier: Option<SignedContextVerifier>,
        channels: Arc<GrpcChannelResolver>,
    ) -> flare_im_server_runtime::error::Result<Self> {
        Ok(Self {
            query_handler,
            staff_verifier,
            head_verifier: None,
            trusted_integrations: TrustedIntegrationPrincipals::default(),
            roster_policy_endpoint: None,
            channels,
        })
    }

    /// 会话头读的验签器与受信业务集成名单。
    pub fn with_head_readers(
        mut self,
        verifier: Option<SignedContextVerifier>,
        trusted_integrations: TrustedIntegrationPrincipals,
    ) -> Self {
        self.head_verifier = verifier;
        self.trusted_integrations = trusted_integrations;
        self
    }

    /// 外部名册策略服务地址（`services.storage_reader.roster_policy_url`）。
    pub fn with_roster_policy_endpoint(mut self, endpoint: Option<String>) -> Self {
        self.roster_policy_endpoint = endpoint;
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
            .head_verifier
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

    async fn protect_group_history<'a>(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        messages: impl Iterator<Item = &'a mut flare_proto::Message>,
    ) {
        if trusted_internal_reader(ctx) {
            return;
        }
        let system_messages: Vec<_> = messages
            .filter_map(|message| {
                let channel = group_notice_channel(message)?.to_owned();
                Some((channel, message))
            })
            .collect();
        if system_messages.is_empty() {
            return;
        }
        let mut channels: Vec<_> = system_messages
            .iter()
            .map(|(channel, _)| channel.clone())
            .collect();
        channels.sort_unstable();
        channels.dedup();
        channels.retain(|channel| !channel.is_empty());
        let visibility = check_channels(
            &self.channels,
            self.roster_policy_endpoint.as_deref(),
            ctx,
            &channels,
        )
        .await
        .unwrap_or_default();
        for (channel, message) in system_messages {
            protect_group_notice(
                message,
                ctx.user_id(),
                visibility.allows_full_roster(&channel, true),
            );
        }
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
        let verifier = self
            .staff_verifier
            .as_ref()
            .ok_or_else(|| Status::unauthenticated("staff context verifier not configured"))?;
        let staff = require_staff(request, verifier, permission)?;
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
        let Some(verifier) = self.staff_verifier.as_ref() else {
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

const GROUP_NOTICE_EVENT_ID: &str = "flare.im.event_id";
const GROUP_NOTICE_EVENT_TYPE: &str = "flare.im.event_type";
const GROUP_NOTICE_AUDIENCE: &str = "flare.im.recipient_user_ids";

fn group_notice_channel(message: &flare_proto::Message) -> Option<&str> {
    use flare_proto::common::{ConversationType, message_content::Content};
    match message.content.as_ref()?.content.as_ref()? {
        Content::System(notice)
            if message.conversation_type == ConversationType::Group as i32
                && (notice.attributes.contains_key(GROUP_NOTICE_AUDIENCE)
                    || notice.event_kind.starts_with("group.member_")
                    || notice.event_kind == "group.owner_transferred") =>
        {
            Some(if message.channel_id.is_empty() {
                notice
                    .attributes
                    .get("group_id")
                    .map(String::as_str)
                    .unwrap_or_default()
            } else {
                message.channel_id.as_str()
            })
        }
        // A group notice names its audience; the notification type is the business's own.
        Content::Notification(notice)
            if notice.attributes.contains_key(GROUP_NOTICE_AUDIENCE)
                && (message.conversation_type == ConversationType::Group as i32
                    || notice.attributes.contains_key("group_id")) =>
        {
            Some(
                notice
                    .attributes
                    .get("group_id")
                    .map(String::as_str)
                    .unwrap_or(message.channel_id.as_str()),
            )
        }
        _ => None,
    }
}

fn protect_group_notice(
    message: &mut flare_proto::Message,
    viewer: Option<&str>,
    allow_identities: bool,
) {
    use flare_proto::common::message_content::Content;
    let Some(content) = message
        .content
        .as_mut()
        .and_then(|content| content.content.as_mut())
    else {
        return;
    };
    if !allow_identities {
        // Preserve sequence and message identity so history paging and gap detection still work.
        message.sender_id = "system".into();
        match content {
            Content::System(notice) => {
                notice.event_kind = "group.activity".into();
                notice.body.clear();
                notice.attributes.clear();
                notice.payload.clear();
            }
            Content::Notification(notice) => {
                notice.notification_type = "group.activity".into();
                notice.title.clear();
                notice.body.clear();
                notice.attributes.clear();
                notice.target_user_ids.clear();
                notice.target_role_id.clear();
                notice.notify_all = false;
                notice.show_badge = false;
                notice.show_in_list = false;
                notice.play_sound = false;
            }
            _ => {}
        }
        return;
    }
    let Content::System(notice) = content else {
        return;
    };
    if let Some(audience) = notice.attributes.remove(GROUP_NOTICE_AUDIENCE) {
        let recipient = viewer.filter(|viewer| {
            serde_json::from_str::<Vec<String>>(&audience)
                .ok()
                .is_some_and(|users| users.iter().any(|user| user == viewer))
        });
        if let Some(recipient) = recipient
            && let Ok(narrowed) = serde_json::to_string(&[recipient])
        {
            notice
                .attributes
                .insert(GROUP_NOTICE_AUDIENCE.into(), narrowed);
            return;
        }
        // A historical reader outside the original audience may see the timeline notice when
        // otherwise authorized, but cannot treat it as an event directed to their account.
        notice.attributes.remove(GROUP_NOTICE_EVENT_ID);
        notice.attributes.remove(GROUP_NOTICE_EVENT_TYPE);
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

fn message_event_limit(pagination: Option<&flare_proto::common::Pagination>) -> i32 {
    pagination
        .map(|pagination| pagination.limit)
        .unwrap_or(100)
        .clamp(1, 500)
}

fn message_event_offset(pagination: Option<&flare_proto::common::Pagination>) -> i64 {
    pagination
        .and_then(|pagination| pagination.cursor.trim().parse::<i64>().ok())
        .unwrap_or_default()
        .max(0)
}

fn message_event_type_filter(event_types: &[i32]) -> Result<Option<Vec<EventType>>, Status> {
    if event_types.is_empty() {
        return Ok(None);
    }

    let mut filter = Vec::with_capacity(event_types.len());
    for event_type in event_types {
        let converted = event_type_from_proto_i32(*event_type);
        if converted == EventType::Unspecified {
            return Err(Status::invalid_argument(format!(
                "unknown message event type: {event_type}"
            )));
        }
        filter.push(converted);
    }
    Ok(Some(filter))
}

fn message_write_ledger_limit(pagination: Option<&flare_proto::common::Pagination>) -> i64 {
    pagination
        .map(|pagination| pagination.limit)
        .unwrap_or(100)
        .clamp(1, 500) as i64
}

fn message_write_ledger_offset(pagination: Option<&flare_proto::common::Pagination>) -> i64 {
    pagination
        .and_then(|pagination| pagination.cursor.trim().parse::<i64>().ok())
        .unwrap_or_default()
        .max(0)
}

fn optional_trimmed(value: &str) -> Option<String> {
    let value = value.trim();
    if value.is_empty() {
        None
    } else {
        Some(value.to_string())
    }
}

fn optional_ledger_timestamp(
    value: i64,
    field: &str,
) -> Result<Option<chrono::DateTime<Utc>>, Status> {
    if value == 0 {
        return Ok(None);
    }
    Utc.timestamp_opt(value, 0)
        .single()
        .map(Some)
        .ok_or_else(|| Status::invalid_argument(format!("{field} is not a valid unix second")))
}

fn message_write_ledger_query(
    ctx: &flare_im_core_contracts::Ctx,
    req: QueryMessageWriteLedgerRequest,
) -> Result<MessageWriteLedgerQuery, Status> {
    let context_app_id = ctx
        .app_id()
        .map(str::trim)
        .filter(|app_id| !app_id.is_empty())
        .map(ToOwned::to_owned);
    let request_app_id = optional_trimmed(&req.app_id);
    let app_id = match (context_app_id, request_app_id) {
        (Some(context_app_id), Some(request_app_id)) if context_app_id != request_app_id => {
            return Err(Status::permission_denied(
                "app_id does not match authenticated context",
            ));
        }
        (Some(context_app_id), _) => context_app_id,
        (None, Some(request_app_id)) => request_app_id,
        (None, None) => return Err(Status::invalid_argument("app_id is required")),
    };

    let server_id = optional_trimmed(&req.server_id);
    let conversation_id = optional_trimmed(&req.conversation_id);
    let write_state = optional_trimmed(&req.write_state);
    let updated_after = optional_ledger_timestamp(req.updated_after, "updated_after")?;
    let updated_before = optional_ledger_timestamp(req.updated_before, "updated_before")?;
    if let (Some(after), Some(before)) = (updated_after.as_ref(), updated_before.as_ref())
        && before < after
    {
        return Err(Status::invalid_argument(
            "updated_before must be greater than or equal to updated_after",
        ));
    }

    if server_id.is_none()
        && conversation_id.is_none()
        && write_state.is_none()
        && !req.failed_only
        && updated_after.is_none()
        && updated_before.is_none()
    {
        return Err(Status::invalid_argument(
            "message write ledger query requires server_id, conversation_id, write_state, failed_only, or updated time range",
        ));
    }

    Ok(MessageWriteLedgerQuery {
        app_id,
        server_id,
        conversation_id,
        write_state,
        failed_only: req.failed_only,
        updated_after,
        updated_before,
        limit: message_write_ledger_limit(req.pagination.as_ref()),
        offset: message_write_ledger_offset(req.pagination.as_ref()),
    })
}

fn ledger_timestamp(value: chrono::DateTime<Utc>) -> prost_types::Timestamp {
    prost_types::Timestamp {
        seconds: value.timestamp(),
        nanos: value.timestamp_subsec_nanos() as i32,
    }
}

fn optional_ledger_timestamp_proto(
    value: Option<chrono::DateTime<Utc>>,
) -> Option<prost_types::Timestamp> {
    value.map(ledger_timestamp)
}

fn message_write_ledger_entry_to_proto(
    entry: DomainMessageWriteLedgerEntry,
) -> flare_grpc_proto::storage::MessageWriteLedgerEntry {
    flare_grpc_proto::storage::MessageWriteLedgerEntry {
        app_id: entry.app_id,
        server_id: entry.server_id,
        conversation_id: entry.conversation_id,
        seq: entry.seq,
        write_state: entry.write_state,
        archive_persisted_at: optional_ledger_timestamp_proto(entry.archive_persisted_at),
        storage_persisted_at: optional_ledger_timestamp_proto(entry.storage_persisted_at),
        wal_cleaned_at: optional_ledger_timestamp_proto(entry.wal_cleaned_at),
        ack_published_at: optional_ledger_timestamp_proto(entry.ack_published_at),
        failed_at: optional_ledger_timestamp_proto(entry.failed_at),
        last_error: entry.last_error.unwrap_or_default(),
        created_at: Some(ledger_timestamp(entry.created_at)),
        updated_at: Some(ledger_timestamp(entry.updated_at)),
    }
}

fn message_export_task_draft(
    ctx: &flare_im_core_contracts::Ctx,
    req: ExportMessagesRequest,
) -> Result<MessageExportTaskDraft, Status> {
    let app_id = ctx
        .app_id()
        .map(str::trim)
        .filter(|app_id| !app_id.is_empty())
        .ok_or_else(|| Status::invalid_argument("app_id is required"))?
        .to_string();
    let conversation_id = req.conversation_id.trim();
    if conversation_id.is_empty() {
        return Err(Status::invalid_argument("conversation_id is required"));
    }
    let time_range = req
        .time_range
        .ok_or_else(|| Status::invalid_argument("time_range is required"))?;
    let start_time = time_range
        .start_time
        .ok_or_else(|| Status::invalid_argument("time_range.start_time is required"))?;
    let end_time = time_range
        .end_time
        .ok_or_else(|| Status::invalid_argument("time_range.end_time is required"))?;
    if end_time <= start_time {
        return Err(Status::invalid_argument(
            "time_range.end_time must be greater than start_time",
        ));
    }

    let filters: Vec<ExportFilter> = req
        .filters
        .iter()
        .map(|filter| ExportFilter {
            field: filter.field.clone(),
            op: filter.op,
            values: filter.values.clone(),
        })
        .collect();
    let request_id = ctx.request_id().to_string();
    let trace_id = ctx.trace_id().to_string();
    let task_id = stable_export_task_id(
        &app_id,
        conversation_id,
        start_time,
        end_time,
        &filters,
        &request_id,
    );

    Ok(MessageExportTaskDraft {
        task_id,
        app_id,
        conversation_id: conversation_id.to_string(),
        start_time,
        end_time,
        filters,
        requested_by: ctx.user_id().map(ToOwned::to_owned),
        request_id,
        trace_id,
    })
}

fn stable_export_task_id(
    app_id: &str,
    conversation_id: &str,
    start_time: i64,
    end_time: i64,
    filters: &[ExportFilter],
    request_id: &str,
) -> String {
    let mut hasher = Sha256::new();
    hasher.update(app_id.as_bytes());
    hasher.update(b"\0");
    hasher.update(conversation_id.as_bytes());
    hasher.update(b"\0");
    hasher.update(start_time.to_be_bytes());
    hasher.update(end_time.to_be_bytes());
    hasher.update(b"\0");
    hasher.update(
        serde_json::to_string(filters)
            .unwrap_or_default()
            .as_bytes(),
    );
    hasher.update(b"\0");
    hasher.update(request_id.as_bytes());
    let digest = hasher.finalize();
    format!("export_{:x}", &digest)[..32].to_string()
}

#[tonic::async_trait]
impl<M> StorageReaderService for StorageReaderGrpcHandler<M>
where
    M: MessageStorage + Send + Sync + Clone + 'static,
{
    async fn query_messages(
        &self,
        request: Request<QueryMessagesRequest>,
    ) -> Result<Response<QueryMessagesResponse>, Status> {
        // 从请求中提取上下文
        let ctx = self.signed_read_ctx(&request)?;

        let req = request.into_inner();
        let cursor_clone = req.cursor.clone();

        let query = QueryMessagesQuery {
            conversation_id: req.conversation_id,
            start_time: req.start_time,
            end_time: req.end_time,
            limit: req.limit,
            cursor: if req.cursor.is_empty() {
                None
            } else {
                Some(req.cursor)
            },
            include_burned_placeholder: req.include_burned_placeholder,
        };

        match self
            .query_handler
            .handle_query_messages_with_pagination(&ctx, query)
            .await
        {
            Ok(result) => {
                // 转换消息为 proto 类型
                let mut proto_messages: Vec<flare_proto::Message> = result
                    .messages
                    .into_iter()
                    .map(|msg| message_to_proto(&msg))
                    .collect();
                self.protect_group_history(&ctx, proto_messages.iter_mut())
                    .await;

                Ok(Response::new(QueryMessagesResponse {
                    messages: proto_messages,
                    next_cursor: result.next_cursor.clone(),
                    has_more: result.has_more,
                    pagination: Some(flare_proto::common::Pagination {
                        cursor: cursor_clone,
                        limit: req.limit,
                        has_more: result.has_more,
                        previous_cursor: String::new(),
                        total_size: result.total_size,
                    }),
                }))
            }
            Err(err) => {
                error!(error = ?err, "Failed to query messages");
                Err(storage_failure(&err, StorageRead::Listing))
            }
        }
    }

    async fn query_messages_by_seq(
        &self,
        request: Request<QueryMessagesBySeqRequest>,
    ) -> Result<Response<QueryMessagesBySeqResponse>, Status> {
        // 从请求中提取上下文
        let ctx = self.signed_read_ctx(&request)?;

        let req = request.into_inner();
        let user_id = bound_read_user(&ctx, req.user_id)?;
        let requested_limit = req.limit.max(1);
        let is_backfill_tail_page = crate::domain::read_repo::is_backfill_tail_page(
            req.after_seq,
            (req.before_seq != 0).then_some(req.before_seq),
        );

        let query = QueryMessagesBySeqQuery {
            conversation_id: req.conversation_id,
            after_seq: req.after_seq,
            before_seq: if req.before_seq == 0 {
                None
            } else {
                Some(req.before_seq)
            },
            limit: requested_limit + 1,
            user_id,
            include_burned_placeholder: req.include_burned_placeholder,
        };

        match self
            .query_handler
            .handle_query_messages_by_seq(&ctx, query)
            .await
        {
            Ok((messages, last_seq)) => {
                let mut messages = messages;
                let has_more = messages.len() as i32 > requested_limit;
                if has_more {
                    let requested_limit = requested_limit as usize;
                    if is_backfill_tail_page {
                        let overflow = messages.len().saturating_sub(requested_limit);
                        messages.drain(0..overflow);
                    } else {
                        messages.truncate(requested_limit);
                    }
                }
                let last_seq = messages
                    .last()
                    .and_then(|msg| extract_seq_from_message(&message_to_proto(msg)))
                    .or(last_seq)
                    .unwrap_or(0);

                // 转换消息为 proto 类型
                let mut proto_messages: Vec<flare_proto::Message> = messages
                    .into_iter()
                    .map(|msg| message_to_proto(&msg))
                    .collect();
                self.protect_group_history(&ctx, proto_messages.iter_mut())
                    .await;

                // 构建基于 seq 的游标
                let next_cursor = proto_messages
                    .last()
                    .and_then(|msg| {
                        msg.attributes
                            .get("seq")
                            .map(|seq_str| format!("seq:{}:{}", seq_str, msg.server_id))
                    })
                    .unwrap_or_default();

                Ok(Response::new(QueryMessagesBySeqResponse {
                    messages: proto_messages,
                    next_cursor: next_cursor.clone(),
                    has_more,
                    last_seq,
                }))
            }
            Err(err) => {
                error!(error = ?err, "Failed to query messages by seq");
                Err(storage_failure(&err, StorageRead::Listing))
            }
        }
    }

    async fn query_conversations_message_windows(
        &self,
        request: Request<QueryConversationsMessageWindowsRequest>,
    ) -> Result<Response<QueryConversationsMessageWindowsResponse>, Status> {
        let ctx = self.signed_read_ctx(&request)?;
        let req = request.into_inner();
        let user_id = bound_read_user(&ctx, req.user_id)?;
        let targets: Vec<(String, i64)> = req
            .targets
            .iter()
            .map(|t| (t.conversation_id.clone(), t.after_seq))
            .collect();

        match self
            .query_handler
            .handle_query_conversations_message_windows(
                &ctx,
                &targets,
                user_id.as_deref(),
                req.per_conversation_limit,
                req.newest_window,
                req.include_burned_placeholder,
            )
            .await
        {
            Ok(windows) => {
                let mut windows: Vec<_> = windows
                    .into_iter()
                    .map(|(conversation_id, messages)| {
                        // 按值转换：move 内容字节/字符串，整页免深拷贝。
                        let proto_messages: Vec<flare_proto::Message> =
                            messages.into_iter().map(message_into_proto).collect();
                        let last_seq = proto_messages
                            .last()
                            .and_then(extract_seq_from_message)
                            .unwrap_or(0);
                        ConversationMessageWindow {
                            conversation_id,
                            messages: proto_messages,
                            last_seq,
                        }
                    })
                    .collect();
                self.protect_group_history(
                    &ctx,
                    windows
                        .iter_mut()
                        .flat_map(|window| window.messages.iter_mut()),
                )
                .await;
                Ok(Response::new(QueryConversationsMessageWindowsResponse {
                    windows,
                }))
            }
            Err(err) => {
                error!(error = ?err, "Failed to query conversations message windows");
                Err(storage_failure(&err, StorageRead::Listing))
            }
        }
    }

    async fn search_messages(
        &self,
        request: Request<SearchMessagesRequest>,
    ) -> Result<Response<SearchMessagesResponse>, Status> {
        let ctx = self.admin_ctx(&request, MESSAGES_READ)?;

        let req = request.into_inner();

        // 解析时间范围
        let (start_time, end_time) = if let Some(time_range) = &req.time_range {
            let start = time_range
                .start_time
                .as_ref()
                .and_then(|ts| Utc.timestamp_millis_opt(*ts).single());
            let end = time_range
                .end_time
                .as_ref()
                .and_then(|ts| Utc.timestamp_millis_opt(*ts).single());
            (start, end)
        } else {
            (None, None)
        };

        let query = SearchMessagesQuery {
            filters: req
                .filters
                .iter()
                .map(filter_expression_from_proto)
                .collect(),
            start_time: start_time.map(|dt| dt.timestamp()).unwrap_or(0),
            end_time: end_time.map(|dt| dt.timestamp()).unwrap_or(0),
            limit: req.pagination.as_ref().map(|p| p.limit).unwrap_or(200),
        };

        match self.query_handler.handle_search_messages(&ctx, query).await {
            Ok(messages) => {
                // 转换消息为 proto 类型
                let proto_messages: Vec<flare_proto::Message> = messages
                    .into_iter()
                    .map(|msg| message_to_proto(&msg))
                    .collect();

                let pagination = req.pagination.clone().map(|mut p| {
                    p.has_more = proto_messages.len() as i32 >= p.limit;
                    p
                });
                Ok(Response::new(SearchMessagesResponse {
                    messages: proto_messages,
                    pagination,
                }))
            }
            Err(err) => {
                error!(error = ?err, "Failed to search messages");
                Err(storage_failure(&err, StorageRead::Listing))
            }
        }
    }

    async fn get_message(
        &self,
        request: Request<GetMessageRequest>,
    ) -> Result<Response<GetMessageResponse>, Status> {
        let ctx = match self.message_operation_ctx(&request)? {
            Some(ctx) => ctx,
            None => self.admin_ctx(&request, MESSAGES_READ)?,
        };

        let req = request.into_inner();

        let query = GetMessageQuery {
            message_id: req.message_id,
        };

        match self.query_handler.handle_get_message(&ctx, query).await {
            Ok(message) => {
                // 转换消息为 proto 类型
                let proto_message = message.map(|msg| message_to_proto(&msg));
                Ok(Response::new(GetMessageResponse {
                    message: proto_message,
                }))
            }
            Err(err) => {
                error!(error = ?err, "Failed to get message");
                Err(storage_failure(&err, StorageRead::Lookup))
            }
        }
    }

    async fn list_message_tags(
        &self,
        request: Request<ListMessageTagsRequest>,
    ) -> Result<Response<ListMessageTagsResponse>, Status> {
        // 从请求中提取上下文
        let ctx = self.signed_read_ctx(&request)?;

        let _req = request.into_inner();

        let query = ListMessageTagsQuery {};

        match self
            .query_handler
            .handle_list_message_tags(&ctx, query)
            .await
        {
            Ok(tags) => Ok(Response::new(ListMessageTagsResponse { tags })),
            // 以前读失败时回空列表，调用方分不清「没有标签」与「存储故障」。
            Err(err) => {
                error!(error = ?err, "Failed to list message tags");
                Err(storage_failure(&err, StorageRead::Listing))
            }
        }
    }

    async fn export_messages(
        &self,
        request: Request<ExportMessagesRequest>,
    ) -> Result<Response<ExportMessagesResponse>, Status> {
        let ctx = self.admin_ctx(&request, MESSAGES_EXPORT)?;
        let draft = message_export_task_draft(&ctx, request.into_inner())?;

        match self
            .query_handler
            .storage()
            .create_message_export_task(&ctx, draft)
            .staff_audit(&ctx, "storage-reader")
            .await
        {
            Ok(export_task_id) => Ok(Response::new(ExportMessagesResponse { export_task_id })),
            Err(err) => {
                error!(error = ?err, "create message export task failed");
                Err(storage_failure(&err, StorageRead::Listing))
            }
        }
    }

    async fn query_message_events(
        &self,
        request: Request<QueryMessageEventsRequest>,
    ) -> Result<Response<QueryMessageEventsResponse>, Status> {
        let ctx = self.admin_ctx(&request, MESSAGES_READ)?;
        let req = request.into_inner();
        if req.message_id.trim().is_empty() {
            return Err(Status::invalid_argument("message_id is required"));
        }

        let limit = message_event_limit(req.pagination.as_ref());
        let offset = message_event_offset(req.pagination.as_ref());
        let event_type_filter = message_event_type_filter(&req.event_types)?;
        let event_type_filter = event_type_filter.as_deref();

        match self
            .query_handler
            .storage()
            .query_message_events(&ctx, &req.message_id, event_type_filter, limit, offset)
            .await
        {
            Ok((events, has_more)) => {
                let event_count = events.len() as i64;
                let next_cursor = if has_more {
                    (offset + event_count).to_string()
                } else {
                    String::new()
                };
                let previous_cursor = req
                    .pagination
                    .as_ref()
                    .map(|pagination| pagination.cursor.clone())
                    .unwrap_or_default();
                Ok(Response::new(QueryMessageEventsResponse {
                    events: events.iter().map(event_to_proto_or_default).collect(),
                    pagination: Some(flare_proto::common::Pagination {
                        cursor: next_cursor,
                        limit,
                        has_more,
                        previous_cursor,
                        total_size: 0,
                    }),
                }))
            }
            Err(err) => {
                error!(error = ?err, message_id = %req.message_id, "query_message_events failed");
                Err(storage_failure(&err, StorageRead::Lookup))
            }
        }
    }

    async fn query_message_write_ledger(
        &self,
        request: Request<QueryMessageWriteLedgerRequest>,
    ) -> Result<Response<QueryMessageWriteLedgerResponse>, Status> {
        let ctx = self.admin_ctx(&request, MESSAGES_READ)?;
        let req = request.into_inner();
        let offset = message_write_ledger_offset(req.pagination.as_ref());
        let query = message_write_ledger_query(&ctx, req)?;

        match self
            .query_handler
            .handle_query_message_write_ledger(&ctx, query.clone())
            .await
        {
            Ok((entries, has_more)) => {
                let entry_count = entries.len() as i64;
                let next_cursor = if has_more {
                    (offset + entry_count).to_string()
                } else {
                    String::new()
                };
                Ok(Response::new(QueryMessageWriteLedgerResponse {
                    entries: entries
                        .into_iter()
                        .map(message_write_ledger_entry_to_proto)
                        .collect(),
                    pagination: Some(flare_proto::common::Pagination {
                        cursor: next_cursor,
                        limit: query.limit as i32,
                        has_more,
                        previous_cursor: offset.to_string(),
                        total_size: entry_count,
                    }),
                }))
            }
            Err(err) => {
                error!(error = ?err, app_id = %query.app_id, "query_message_write_ledger failed");
                Err(storage_failure(&err, StorageRead::Listing))
            }
        }
    }

    async fn query_message_edit_history(
        &self,
        request: Request<QueryMessageEditHistoryRequest>,
    ) -> Result<Response<QueryMessageEditHistoryResponse>, Status> {
        let ctx = self.signed_read_ctx(&request)?;
        let req = request.into_inner();
        if req.message_id.trim().is_empty() {
            return Err(Status::invalid_argument("message_id is required"));
        }
        let limit = message_event_limit(req.pagination.as_ref());
        let offset = message_event_offset(req.pagination.as_ref());

        match self
            .query_handler
            .storage()
            .query_message_edit_history(&ctx, &req.message_id)
            .await
        {
            Ok(items) => {
                let total_size = items.len() as i64;
                let page: Vec<_> = items
                    .into_iter()
                    .skip(offset as usize)
                    .take(limit as usize)
                    .collect();
                let has_more = offset + (page.len() as i64) < total_size;
                let next_cursor = if has_more {
                    (offset + page.len() as i64).to_string()
                } else {
                    String::new()
                };
                Ok(Response::new(QueryMessageEditHistoryResponse {
                    edit_history: page.iter().map(edit_history_entry_to_proto).collect(),
                    pagination: Some(flare_proto::common::Pagination {
                        cursor: next_cursor,
                        limit,
                        has_more,
                        previous_cursor: offset.to_string(),
                        total_size,
                    }),
                }))
            }
            Err(err) => {
                error!(error = ?err, message_id = %req.message_id, "query_message_edit_history failed");
                Err(storage_failure(&err, StorageRead::Lookup))
            }
        }
    }

    async fn query_message_read_list(
        &self,
        request: Request<QueryMessageReadListRequest>,
    ) -> Result<Response<QueryMessageReadListResponse>, Status> {
        let ctx = self.signed_read_ctx(&request)?;
        let req = request.into_inner();
        if req.message_id.trim().is_empty() {
            return Err(Status::invalid_argument("message_id is required"));
        }
        let limit = message_event_limit(req.pagination.as_ref());
        let offset = message_event_offset(req.pagination.as_ref());

        match self
            .query_handler
            .storage()
            .query_message_read_records(&ctx, &req.message_id)
            .await
        {
            Ok(items) => {
                let total_size = items.len() as i64;
                let page: Vec<_> = items
                    .into_iter()
                    .skip(offset as usize)
                    .take(limit as usize)
                    .collect();
                let has_more = offset + (page.len() as i64) < total_size;
                let next_cursor = if has_more {
                    (offset + page.len() as i64).to_string()
                } else {
                    String::new()
                };
                Ok(Response::new(QueryMessageReadListResponse {
                    read_list: page.iter().map(read_list_entry_to_proto).collect(),
                    pagination: Some(flare_proto::common::Pagination {
                        cursor: next_cursor,
                        limit,
                        has_more,
                        previous_cursor: offset.to_string(),
                        total_size,
                    }),
                }))
            }
            Err(err) => {
                error!(error = ?err, message_id = %req.message_id, "query_message_read_list failed");
                Err(storage_failure(&err, StorageRead::Lookup))
            }
        }
    }

    async fn query_message_marks(
        &self,
        request: Request<QueryMessageMarksRequest>,
    ) -> Result<Response<QueryMessageMarksResponse>, Status> {
        let ctx = self.signed_read_ctx(&request)?;
        let req = request.into_inner();
        if req.message_id.trim().is_empty() {
            return Err(Status::invalid_argument("message_id is required"));
        }
        let limit = message_event_limit(req.pagination.as_ref());
        let offset = message_event_offset(req.pagination.as_ref());

        match self
            .query_handler
            .storage()
            .query_message_marks(&ctx, &req.message_id)
            .await
        {
            Ok(items) => {
                let total_size = items.len() as i64;
                let page: Vec<_> = items
                    .into_iter()
                    .skip(offset as usize)
                    .take(limit as usize)
                    .collect();
                let has_more = offset + (page.len() as i64) < total_size;
                let next_cursor = if has_more {
                    (offset + page.len() as i64).to_string()
                } else {
                    String::new()
                };
                Ok(Response::new(QueryMessageMarksResponse {
                    marks: page.iter().map(mark_entry_to_proto).collect(),
                    pagination: Some(flare_proto::common::Pagination {
                        cursor: next_cursor,
                        limit,
                        has_more,
                        previous_cursor: offset.to_string(),
                        total_size,
                    }),
                }))
            }
            Err(err) => {
                error!(error = ?err, message_id = %req.message_id, "query_message_marks failed");
                Err(storage_failure(&err, StorageRead::Lookup))
            }
        }
    }

    async fn query_message_reactions(
        &self,
        request: Request<QueryMessageReactionsRequest>,
    ) -> Result<Response<QueryMessageReactionsResponse>, Status> {
        let ctx = self.signed_read_ctx(&request)?;
        let req = request.into_inner();
        if req.message_id.trim().is_empty() {
            return Err(Status::invalid_argument("message_id is required"));
        }

        match self
            .query_handler
            .storage()
            .query_message_reactions(&ctx, &req.message_id)
            .await
        {
            Ok(items) => {
                let reactions = items.iter().map(reaction_item_to_proto).collect();
                Ok(Response::new(QueryMessageReactionsResponse {
                    reactions,
                    pagination: req.pagination,
                }))
            }
            Err(err) => {
                error!(error = ?err, message_id = %req.message_id, "query_message_reactions failed");
                Err(storage_failure(&err, StorageRead::Lookup))
            }
        }
    }

    async fn query_conversation_events(
        &self,
        request: Request<QueryConversationEventsRequest>,
    ) -> Result<Response<QueryConversationEventsResponse>, Status> {
        let ctx = self.signed_read_ctx(&request)?;
        let req = request.into_inner();
        if req.conversation_id.trim().is_empty() {
            return Err(Status::invalid_argument("conversation_id is required"));
        }
        match self
            .query_handler
            .query_conversation_events_page(
                &ctx,
                QueryConversationEventsQuery {
                    conversation_id: req.conversation_id,
                    after_seq: req.after_seq,
                    before_seq: req.before_seq,
                    limit: req.limit,
                    event_type_filter: req.event_type_filter,
                },
                event_to_proto_or_default,
            )
            .await
        {
            Ok((mut events, last_seq, has_more, next_cursor)) => {
                use flare_proto::common::event::Payload;
                self.protect_group_history(
                    &ctx,
                    events
                        .iter_mut()
                        .filter_map(|event| match event.payload.as_mut() {
                            Some(Payload::Message(message)) => Some(message),
                            _ => None,
                        }),
                )
                .await;
                Ok(Response::new(QueryConversationEventsResponse {
                    events,
                    last_seq,
                    has_more,
                    next_cursor,
                }))
            }
            Err(err) => {
                error!(error = ?err, "query_conversation_events failed");
                Err(storage_failure(&err, StorageRead::Listing))
            }
        }
    }

    async fn get_conversation_message_head(
        &self,
        request: Request<GetConversationMessageHeadRequest>,
    ) -> Result<Response<GetConversationMessageHeadResponse>, Status> {
        let ctx = self.head_read_ctx(&request)?;
        let req = request.into_inner();
        if req.conversation_id.trim().is_empty() {
            return Err(Status::invalid_argument("conversation_id is required"));
        }
        match self
            .query_handler
            .get_conversation_message_head_grpc(&ctx, &req.conversation_id)
            .await
        {
            Ok(Some(head)) => Ok(Response::new(GetConversationMessageHeadResponse {
                max_seq: head.max_seq,
                last_message_id: head.last_message_id,
                last_timestamp: datetime_to_timestamp(head.last_at),
            })),
            Ok(None) => Ok(Response::new(GetConversationMessageHeadResponse {
                max_seq: 0,
                last_message_id: String::new(),
                last_timestamp: None,
            })),
            Err(err) => {
                error!(error = ?err, "get_conversation_message_head failed");
                Err(storage_failure(&err, StorageRead::Listing))
            }
        }
    }
}

/// The most ids one `LocateMessages` call may name: a read receipt's visible page.
pub const MAX_LOCATED_MESSAGES: usize = 50;
/// The longest server message id a lookup accepts.
const MAX_LOCATED_MESSAGE_ID_BYTES: usize = 128;

/// 1..=[`MAX_LOCATED_MESSAGES`] distinct, non-blank ids of at most
/// [`MAX_LOCATED_MESSAGE_ID_BYTES`].
fn valid_located_ids(ids: &[String]) -> bool {
    let mut distinct = std::collections::HashSet::with_capacity(ids.len());
    !ids.is_empty()
        && ids.len() <= MAX_LOCATED_MESSAGES
        && ids.iter().all(|id| {
            !id.trim().is_empty()
                && id.len() <= MAX_LOCATED_MESSAGE_ID_BYTES
                && distinct.insert(id.as_str())
        })
}

#[tonic::async_trait]
impl<M> StorageMessageLookupService for StorageReaderGrpcHandler<M>
where
    M: MessageStorage + Send + Sync + Clone + 'static,
{
    /// Where a batch of messages is, for an operation check made as the Orchestrator itself (the
    /// same identity `GetMessage` admits for one, see [`MESSAGE_OPERATION_READERS`]): one index
    /// lookup for the whole batch, no content. Every other caller is refused.
    async fn locate_messages(
        &self,
        request: Request<LocateMessagesRequest>,
    ) -> Result<Response<LocateMessagesResponse>, Status> {
        let ctx = self.message_operation_ctx(&request)?.ok_or_else(|| {
            Status::permission_denied("message lookups are for message operation checks only")
        })?;
        let ids = request.into_inner().server_msg_ids;
        if !valid_located_ids(&ids) {
            return Err(Status::invalid_argument(format!(
                "1..={MAX_LOCATED_MESSAGES} distinct server_msg_ids are required"
            )));
        }
        match self
            .query_handler
            .storage()
            .locate_messages(&ctx, &ids)
            .await
        {
            Ok(located) => Ok(Response::new(LocateMessagesResponse {
                messages: located
                    .into_iter()
                    .map(|(server_msg_id, conversation_id)| LocatedMessage {
                        server_msg_id,
                        conversation_id,
                    })
                    .collect(),
            })),
            Err(err) => {
                error!(error = ?err, ids = ids.len(), "locate_messages failed");
                // No "not found" here: ids not stored are simply absent.
                Err(storage_failure(&err, StorageRead::Listing))
            }
        }
    }
}

#[cfg(test)]
mod tests;
