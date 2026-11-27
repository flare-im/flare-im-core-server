//! gRPC 出站适配器：发现下游 Channel 并调用 Conversation（读 + 游标写）/ Storage Reader。
//!
//! 本模块实现 application 层定义的 Port trait，使用 tonic 框架。

use flare_grpc_proto::conversation::conversation_manage_service_client::ConversationManageServiceClient;
use flare_grpc_proto::conversation::conversation_read_service_client::ConversationReadServiceClient;
use flare_grpc_proto::conversation::user_notification_settings_service_client::UserNotificationSettingsServiceClient;
use flare_grpc_proto::conversation::{
    ConversationBootstrapRequest, GetConversationDetailRequest, GetUserNotificationSettingsRequest,
    ListConversationParticipantsRequest, UpdateConversationUserSettingsRequest,
    UpdateCursorRequest, UpdateUserNotificationSettingsRequest,
};
use flare_grpc_proto::storage::storage_reader_service_client::StorageReaderServiceClient;
use flare_grpc_proto::storage::{
    ConversationWindowTarget, GetConversationMessageHeadRequest, QueryConversationEventsRequest,
    QueryConversationsMessageWindowsRequest, QueryMessagesBySeqRequest,
};
use flare_im_core_contracts::Ctx;
use flare_im_core_contracts::service_names::{CONVERSATION, STORAGE_READER, get_service_name};
use flare_im_core_contracts::tenant::normalize_optional_tenant_id;
use flare_im_core_service_kit::config::FlareAppConfig;
#[cfg(test)]
use flare_im_core_service_kit::config::ServiceRuntimeConfig;
use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, FlareError};
use flare_proto::Message;
use flare_proto::common::UserNotificationSettingsSync;
use prost::Message as _;
use redis::aio::ConnectionManager;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use tokio::sync::Mutex;
use tonic::transport::Channel;
use tracing::warn;

use crate::application::error::discovery_unavailable;
use crate::infrastructure::grpc_error::flare_from_tonic_status;

use crate::domain::model::{
    BootstrapConversation, ConversationBootstrap, ConversationDetailPayload,
    ConversationUserSettings, Participant, ParticipantPage,
};
use crate::domain::ports::{
    BootstrapScope, ConversationEventReadPort, ConversationSyncPort, ConversationVersionChange,
    ConversationVersionIndexPort, CursorAdvance, EnsureConversation, ParticipantPageQuery,
    QueryEventsPage, StorageConversationMessageHead, StorageReadPort, UserSettingsPatch,
};

/// 下游请求：调用方元数据，另把入站验过签的 `x-flare-ctx` 原样转发。会话与 Storage Reader 的
/// 读接口以签名为准；两者一致，所以元数据不会被判为冲突。入站没有签名时不发：下游只收签名的调用。
fn request_with_context<T>(payload: T, ctx: &Ctx) -> Result<tonic::Request<T>, FlareError> {
    let mut request = flare_im_server_runtime::client::request_with_context(payload, ctx);
    match flare_im_server_runtime::client::forward_signed_context(&mut request, ctx) {
        Ok(true) => Ok(request),
        Ok(false) => Err(unsigned_read("the inbound call carries no signed context")),
        Err(status) => Err(unsigned_read(status.message())),
    }
}

fn unsigned_read(reason: &str) -> FlareError {
    warn!(
        reason,
        "downstream read refused: no signed context to forward"
    );
    ErrorBuilder::new(
        ErrorCode::AuthenticationFailed,
        format!("signed context required: {reason}"),
    )
    .build_error()
}

/// gRPC 同步适配器（基于 tonic）
///
/// 实现 domain 的 Port trait，通过 gRPC 调用下游服务；会话版本索引读 Redis（未配置时不给版本提示）。
#[derive(Clone)]
pub struct GrpcSyncAdapters {
    version_index_redis: Option<Arc<redis::Client>>,
    /// 进程级 gRPC 通道解析器（经注册中心发现下游，失败回退静态地址）。
    channels: Arc<flare_im_core_service_kit::discovery::GrpcChannelResolver>,
    /// 已建好的下游通道，按静态地址或服务名缓存；克隆出来的适配器共用这一份。
    channel_cache: Arc<Mutex<HashMap<String, Channel>>>,
}

fn static_sync_endpoint(
    app: &FlareAppConfig,
    static_registry_mode: bool,
    service_name: &str,
) -> Result<Option<String>, FlareError> {
    if !static_registry_mode {
        return Ok(None);
    }
    if !matches!(service_name, CONVERSATION | STORAGE_READER) {
        return Err(ErrorBuilder::new(
            ErrorCode::ConfigurationError,
            format!("unsupported static sync dependency: {service_name}"),
        )
        .build_error());
    }
    flare_im_core_service_kit::discovery::static_grpc_endpoint_from_app_config(app, service_name)
        .map(Some)
}

#[cfg(test)]
#[path = "sync_static_endpoint_tests.rs"]
mod static_endpoint_tests;

impl GrpcSyncAdapters {
    /// `version_index_redis` 与 `channels` 由 bootstrap 构造后注入。
    pub fn new(
        version_index_redis: Option<Arc<redis::Client>>,
        channels: Arc<flare_im_core_service_kit::discovery::GrpcChannelResolver>,
    ) -> Self {
        Self {
            version_index_redis,
            channels,
            channel_cache: Arc::default(),
        }
    }

    async fn create_channel(&self, dependency: &str) -> Result<Channel, FlareError> {
        let app = flare_im_core_service_kit::config::app_config();
        let service_name = get_service_name(dependency);
        self.create_channel_with_config(app, app.uses_static_registry(), dependency, &service_name)
            .await
    }

    async fn create_channel_with_config(
        &self,
        app: &FlareAppConfig,
        static_registry_mode: bool,
        dependency: &str,
        service_name: &str,
    ) -> Result<Channel, FlareError> {
        let static_endpoint = static_sync_endpoint(app, static_registry_mode, dependency)?;
        let cache_key = static_endpoint.as_deref().unwrap_or(service_name);
        if let Some(channel) = self.channel_cache.lock().await.get(cache_key).cloned() {
            return Ok(channel);
        }

        let channel = match static_endpoint.as_deref() {
            Some(endpoint) => {
                flare_im_core_service_kit::discovery::connect_static_channel(endpoint).await
            }
            None => {
                let fallback = flare_im_core_service_kit::discovery::default_static_grpc_fallback(
                    service_name,
                );
                self.channels
                    .connect_with_fallback(service_name, fallback)
                    .await
            }
        }
        .map_err(|e| discovery_unavailable(service_name, e))?;

        let mut cache = self.channel_cache.lock().await;
        Ok(cache
            .entry(cache_key.to_string())
            .or_insert_with(|| channel.clone())
            .clone())
    }

    async fn conversation_read_client(
        &self,
    ) -> Result<ConversationReadServiceClient<Channel>, FlareError> {
        let ch = self.create_channel(CONVERSATION).await?;
        Ok(ConversationReadServiceClient::new(ch))
    }

    async fn conversation_manage_client(
        &self,
    ) -> Result<ConversationManageServiceClient<Channel>, FlareError> {
        let ch = self.create_channel(CONVERSATION).await?;
        Ok(ConversationManageServiceClient::new(ch))
    }

    async fn user_notification_settings_client(
        &self,
    ) -> Result<UserNotificationSettingsServiceClient<Channel>, FlareError> {
        let name = get_service_name(CONVERSATION);
        let ch = self.create_channel(&name).await?;
        Ok(UserNotificationSettingsServiceClient::new(ch))
    }

    async fn storage_client(&self) -> Result<StorageReaderServiceClient<Channel>, FlareError> {
        let ch = self.create_channel(STORAGE_READER).await?;
        Ok(StorageReaderServiceClient::new(ch))
    }

    async fn conversation_version_redis_connection(
        &self,
    ) -> Result<Option<ConnectionManager>, FlareError> {
        let Some(client) = self.version_index_redis.as_ref() else {
            return Ok(None);
        };
        ConnectionManager::new(client.as_ref().clone())
            .await
            .map(Some)
            .map_err(|err| {
                FlareError::system(format!("Redis conversation version index connect: {err}"))
            })
    }

    /// 会话版本索引键的租户：缺租户时报错，不读租户 "0" 的键（显式的 "0" 照常）。
    fn tenant_id(ctx: &Ctx) -> Result<String, FlareError> {
        normalize_optional_tenant_id(ctx.tenant_id()).ok_or_else(|| {
            ErrorBuilder::new(
                ErrorCode::InvalidParameter,
                "tenant required for the conversation version index",
            )
            .build_error()
        })
    }

    fn conversation_sync_state_key(tenant_id: &str, conversation_id: &str) -> String {
        format!("sync:conversation:{tenant_id}:{conversation_id}:state")
    }

    fn normalized_known_conversation_versions(known: &[(String, u64)]) -> Vec<(String, u64)> {
        let mut versions: BTreeMap<String, u64> = BTreeMap::new();
        for (conversation_id, version) in known {
            let conversation_id = conversation_id.trim();
            if conversation_id.is_empty() {
                continue;
            }
            versions
                .entry(conversation_id.to_string())
                .and_modify(|known_version| *known_version = (*known_version).max(*version))
                .or_insert(*version);
        }
        versions.into_iter().collect()
    }

    fn parse_u64_field(
        state: &HashMap<String, String>,
        field: &str,
        conversation_id: &str,
    ) -> Result<Option<u64>, FlareError> {
        state
            .get(field)
            .map(|value| {
                value.parse::<u64>().map_err(|err| {
                    FlareError::system(format!(
                        "Redis conversation version index invalid {field} for conversation_id={conversation_id}: {err}"
                    ))
                })
            })
            .transpose()
    }

    fn parse_i64_field(
        state: &HashMap<String, String>,
        field: &str,
        conversation_id: &str,
    ) -> Result<Option<i64>, FlareError> {
        state
            .get(field)
            .map(|value| {
                value.parse::<i64>().map_err(|err| {
                    FlareError::system(format!(
                        "Redis conversation version index invalid {field} for conversation_id={conversation_id}: {err}"
                    ))
                })
            })
            .transpose()
    }

    fn conversation_change_from_state(
        conversation_id: &str,
        known_version: u64,
        state: &HashMap<String, String>,
    ) -> Result<Option<ConversationVersionChange>, FlareError> {
        let Some(version) = Self::parse_u64_field(state, "version", conversation_id)? else {
            return Ok(None);
        };
        if version <= known_version {
            return Ok(None);
        }

        let stored_conversation_id = state
            .get("conversation_id")
            .map(|value| value.trim())
            .filter(|value| !value.is_empty())
            .unwrap_or(conversation_id)
            .to_string();

        Ok(Some(ConversationVersionChange {
            conversation_id: stored_conversation_id,
            version,
            max_conversation_seq: Self::parse_u64_field(
                state,
                "max_conversation_seq",
                conversation_id,
            )?
            .unwrap_or_default(),
            updated_at_ms: Self::parse_i64_field(state, "updated_at_ms", conversation_id)?
                .unwrap_or_default(),
        }))
    }
}

impl ConversationSyncPort for GrpcSyncAdapters {
    async fn conversation_bootstrap(
        &self,
        ctx: &Ctx,
        scope: BootstrapScope,
    ) -> Result<ConversationBootstrap, FlareError> {
        let req = ConversationBootstrapRequest {
            client_cursor_map: Default::default(),
            include_recent_messages: false,
            recent_message_limit: 0,
            device_id: scope.device_id,
            device_platform: String::new(),
            updated_after_ms: scope.updated_after_ms,
            max_conversations: scope.max_conversations,
        };
        let mut client = self.conversation_read_client().await?;
        let resp = client
            .conversation_bootstrap(request_with_context(req, ctx)?)
            .await
            .map_err(|e| flare_from_tonic_status(&e))?
            .into_inner();
        Ok(ConversationBootstrap {
            conversations: resp
                .conversations
                .into_iter()
                .map(BootstrapConversation::from)
                .collect(),
            server_cursor_map: resp.server_cursor_map,
        })
    }

    async fn update_sync_cursor(
        &self,
        ctx: &Ctx,
        advance: CursorAdvance,
    ) -> Result<(), FlareError> {
        let req = UpdateCursorRequest {
            conversation_id: advance.conversation_id,
            sync_seq: advance.sync_seq,
            device_id: advance.device_id,
        };
        let mut client = self.conversation_manage_client().await?;
        client
            .update_cursor(request_with_context(req, ctx)?)
            .await
            .map_err(|e| flare_from_tonic_status(&e))?;
        Ok(())
    }

    async fn conversation_detail(
        &self,
        ctx: &Ctx,
        conversation_id: &str,
    ) -> Result<Option<ConversationDetailPayload>, FlareError> {
        let req = GetConversationDetailRequest {
            conversation_id: conversation_id.to_string(),
        };
        let mut client = self.conversation_read_client().await?;
        let resp = client
            .get_conversation_detail(request_with_context(req, ctx)?)
            .await
            .map_err(|e| flare_from_tonic_status(&e))?
            .into_inner();
        Ok(resp.detail.map(|detail| ConversationDetailPayload {
            conversation_id: detail.conversation_id.clone(),
            encoded: detail.encode_to_vec(),
        }))
    }

    async fn list_conversation_participants(
        &self,
        ctx: &Ctx,
        query: ParticipantPageQuery,
    ) -> Result<ParticipantPage, FlareError> {
        let req = participants_request(query);
        let mut client = self.conversation_read_client().await?;
        let resp = client
            .list_conversation_participants(request_with_context(req, ctx)?)
            .await
            .map_err(|e| flare_from_tonic_status(&e))?
            .into_inner();
        Ok(ParticipantPage {
            conversation_id: resp.conversation_id,
            participants: resp
                .participants
                .into_iter()
                .map(Participant::from)
                .collect(),
            next_cursor: resp.next_cursor,
            has_more: resp.has_more,
            participant_version: resp.participant_version,
            member_count: resp.member_count,
        })
    }

    async fn update_conversation_user_settings(
        &self,
        ctx: &Ctx,
        patch: UserSettingsPatch,
    ) -> Result<Option<ConversationUserSettings>, FlareError> {
        let req = UpdateConversationUserSettingsRequest {
            conversation_id: patch.conversation_id,
            is_pinned: patch.is_pinned,
            is_muted: patch.is_muted,
            is_archived: patch.is_archived,
            draft: patch.draft,
            base_settings_version: patch.base_settings_version,
            // 客户端同步协议不带该字段：「只接收@我」由业务侧（群通知设置）投影下来。None = 不修改。
            is_mention_only: None,
            clear_history_through_seq: patch.clear_history_through_seq,
            notify_all: patch.notify_all,
        };
        let mut client = self.conversation_manage_client().await?;
        let resp = client
            .update_conversation_user_settings(request_with_context(req, ctx)?)
            .await
            .map_err(|e| flare_from_tonic_status(&e))?
            .into_inner();
        Ok(resp.settings.map(ConversationUserSettings::from))
    }

    async fn create_conversation(
        &self,
        ctx: &Ctx,
        conversation: EnsureConversation,
    ) -> Result<(), FlareError> {
        // 建群约定（attributes 携带 conversation_id 等）唯一实现在 flare-grpc-proto。
        let req = flare_grpc_proto::ensure_conversation_request(
            &conversation.conversation_id,
            conversation.conversation_type,
            conversation.business_type,
            conversation.member_ids,
            conversation.channel_id,
        );
        let mut client = self.conversation_manage_client().await?;
        client
            .create_conversation(request_with_context(req, ctx)?)
            .await
            .map_err(|e| flare_from_tonic_status(&e))?;
        Ok(())
    }

    async fn get_user_notification_settings(
        &self,
        ctx: &Ctx,
    ) -> Result<Option<Vec<u8>>, FlareError> {
        let mut client = self.user_notification_settings_client().await?;
        let resp = client
            .get_user_notification_settings(request_with_context(
                GetUserNotificationSettingsRequest {},
                ctx,
            )?)
            .await
            .map_err(|e| flare_from_tonic_status(&e))?
            .into_inner();
        Ok(resp.settings.map(|settings| settings.encode_to_vec()))
    }

    async fn update_user_notification_settings(
        &self,
        ctx: &Ctx,
        patch: Vec<u8>,
    ) -> Result<Option<Vec<u8>>, FlareError> {
        let mut client = self.user_notification_settings_client().await?;
        let resp = client
            .update_user_notification_settings(request_with_context(
                user_notification_settings_request(&patch)?,
                ctx,
            )?)
            .await
            .map_err(|e| flare_from_tonic_status(&e))?
            .into_inner();
        Ok(resp.settings.map(|settings| settings.encode_to_vec()))
    }
}

/// 客户端的通知设置补丁 → 会话服务的部分更新请求。
fn participants_request(query: ParticipantPageQuery) -> ListConversationParticipantsRequest {
    ListConversationParticipantsRequest {
        conversation_id: query.conversation_id,
        cursor: query.cursor,
        limit: query.limit,
        include_removed: query.include_removed,
        // 客户端看到的成员表：把会话从自己列表里隐藏的成员仍是成员（会话服务的成员范围）。
        ext: [("members".to_string(), "1".to_string())].into(),
    }
}

fn user_notification_settings_request(
    patch: &[u8],
) -> Result<UpdateUserNotificationSettingsRequest, FlareError> {
    let patch = UserNotificationSettingsSync::decode(patch).map_err(|error| {
        ErrorBuilder::new(
            ErrorCode::InvalidParameter,
            format!("user notification settings patch: {error}"),
        )
        .build_error()
    })?;
    Ok(UpdateUserNotificationSettingsRequest {
        quiet_hours: patch.quiet_hours,
        clear_quiet_hours: patch.clear_quiet_hours,
        preview: patch.preview,
        multi_device: patch.multi_device,
        base_settings_version: patch.base_settings_version,
    })
}

impl StorageReadPort for GrpcSyncAdapters {
    async fn query_messages_by_seq(
        &self,
        ctx: &Ctx,
        conversation_id: &str,
        after_seq: i64,
        before_seq: i64,
        limit: i32,
        user_id: &str,
    ) -> Result<(Vec<Message>, i64), FlareError> {
        let mut client = self.storage_client().await?;
        let resp = client
            .query_messages_by_seq(request_with_context(
                QueryMessagesBySeqRequest {
                    conversation_id: conversation_id.to_string(),
                    after_seq,
                    before_seq,
                    limit,
                    user_id: user_id.to_string(),
                    include_burned_placeholder: false,
                },
                ctx,
            )?)
            .await
            .map_err(|e| flare_from_tonic_status(&e))?
            .into_inner();
        let last_seq = resp.last_seq;
        Ok((resp.messages, last_seq))
    }

    async fn get_conversation_message_head(
        &self,
        ctx: &Ctx,
        conversation_id: &str,
    ) -> Result<StorageConversationMessageHead, FlareError> {
        let mut client = self.storage_client().await?;
        let resp = client
            .get_conversation_message_head(request_with_context(
                GetConversationMessageHeadRequest {
                    conversation_id: conversation_id.to_string(),
                },
                ctx,
            )?)
            .await
            .map_err(|e| flare_from_tonic_status(&e))?
            .into_inner();
        Ok(StorageConversationMessageHead {
            max_seq: resp.max_seq,
            last_message_id: resp.last_message_id,
        })
    }

    async fn query_conversations_message_windows(
        &self,
        ctx: &Ctx,
        targets: &[(String, i64)],
        per_conversation_limit: i32,
        newest_window: bool,
        user_id: &str,
    ) -> Result<Vec<(String, Vec<Message>, i64)>, FlareError> {
        let mut client = self.storage_client().await?;
        let resp = client
            .query_conversations_message_windows(request_with_context(
                QueryConversationsMessageWindowsRequest {
                    targets: targets
                        .iter()
                        .map(|(conversation_id, after_seq)| ConversationWindowTarget {
                            conversation_id: conversation_id.clone(),
                            after_seq: *after_seq,
                        })
                        .collect(),
                    per_conversation_limit,
                    user_id: user_id.to_string(),
                    include_burned_placeholder: false,
                    newest_window,
                },
                ctx,
            )?)
            .await
            .map_err(|e| flare_from_tonic_status(&e))?
            .into_inner();
        Ok(resp
            .windows
            .into_iter()
            .map(|window| (window.conversation_id, window.messages, window.last_seq))
            .collect())
    }
}

impl ConversationEventReadPort for GrpcSyncAdapters {
    async fn query_events_page(
        &self,
        ctx: &Ctx,
        conversation_id: &str,
        after_seq: i64,
        before_seq: i64,
        limit: i32,
        event_types: &[i32],
        include_deleted: bool,
    ) -> Result<QueryEventsPage, FlareError> {
        let _ = include_deleted;
        let mut client = self.storage_client().await?;
        let resp = client
            .query_conversation_events(request_with_context(
                QueryConversationEventsRequest {
                    conversation_id: conversation_id.to_string(),
                    after_seq,
                    before_seq,
                    limit,
                    event_type_filter: event_types.to_vec(),
                },
                ctx,
            )?)
            .await
            .map_err(|e| flare_from_tonic_status(&e))?
            .into_inner();
        Ok(QueryEventsPage {
            events: resp.events,
            last_seq: resp.last_seq,
            has_more: resp.has_more,
            next_cursor: resp.next_cursor,
        })
    }
}

impl ConversationVersionIndexPort for GrpcSyncAdapters {
    async fn diff_known_conversation_versions(
        &self,
        ctx: &Ctx,
        known: &[(String, u64)],
    ) -> Result<Vec<ConversationVersionChange>, FlareError> {
        let known = Self::normalized_known_conversation_versions(known);
        if known.is_empty() {
            return Ok(Vec::new());
        }

        let Some(mut conn) = self.conversation_version_redis_connection().await? else {
            return Ok(Vec::new());
        };

        let tenant_id = Self::tenant_id(ctx)?;
        let mut pipe = redis::pipe();
        for (conversation_id, _) in &known {
            pipe.cmd("HGETALL").arg(Self::conversation_sync_state_key(
                &tenant_id,
                conversation_id,
            ));
        }

        let states: Vec<HashMap<String, String>> =
            pipe.query_async(&mut conn).await.map_err(|err| {
                FlareError::system(format!(
                    "Redis conversation version index diff failed tenant_id={tenant_id} conversation_count={}: {err}",
                    known.len()
                ))
            })?;

        let mut changes = Vec::new();
        for ((conversation_id, known_version), state) in known.into_iter().zip(states) {
            if let Some(change) =
                Self::conversation_change_from_state(&conversation_id, known_version, &state)?
            {
                changes.push(change);
            }
        }
        Ok(changes)
    }
}

#[cfg(test)]
mod tests {
    use super::GrpcSyncAdapters;
    use flare_im_core_contracts::Ctx;
    use flare_im_server_runtime::Context;
    use std::sync::Arc;

    /// 缺租户的读不再落到租户 "0" 的会话版本键（W11-T）；显式租户 "0" 照常。
    #[test]
    fn version_index_tenant_must_come_from_the_context() {
        for missing in [
            Context::with_request_id("req"),
            Context::with_request_id("req").with_tenant_id(" "),
        ] {
            let ctx: Ctx = Arc::new(missing);
            assert!(GrpcSyncAdapters::tenant_id(&ctx).is_err());
        }
        let zero: Ctx = Arc::new(Context::with_request_id("req").with_tenant_id("0"));
        assert_eq!(GrpcSyncAdapters::tenant_id(&zero).unwrap(), "0");
    }

    /// 客户端的通知设置补丁原样翻成会话服务的部分更新；坏载荷报参数错误。
    #[test]
    fn notification_settings_patch_maps_to_the_update_request() {
        use flare_proto::common::{NotificationPreview, QuietHours, UserNotificationSettingsSync};
        use prost::Message as _;

        let quiet = QuietHours {
            start_minute: 22 * 60,
            end_minute: 7 * 60,
            weekdays: 0,
            allow_mentions: true,
        };
        let patch = UserNotificationSettingsSync {
            quiet_hours: Some(quiet),
            clear_quiet_hours: false,
            preview: Some(NotificationPreview::Hidden as i32),
            multi_device: None,
            base_settings_version: 4,
        }
        .encode_to_vec();
        let request = super::user_notification_settings_request(&patch).unwrap();
        assert_eq!(request.quiet_hours, Some(quiet));
        assert!(!request.clear_quiet_hours);
        assert_eq!(request.preview, Some(NotificationPreview::Hidden as i32));
        assert_eq!(request.multi_device, None);
        assert_eq!(request.base_settings_version, 4);

        let error = super::user_notification_settings_request(&[0xff, 0xff]).unwrap_err();
        assert_eq!(
            error.code(),
            Some(flare_im_server_runtime::error::ErrorCode::InvalidParameter)
        );
    }

    /// 参与者分页总按会话服务的成员范围查（`ext["members"] = "1"`），查询字段原样带上。
    #[test]
    fn participant_page_query_asks_for_the_member_scope() {
        let request = super::participants_request(crate::domain::ports::ParticipantPageQuery {
            conversation_id: "c1".to_string(),
            cursor: "cur".to_string(),
            limit: 20,
            include_removed: true,
        });
        assert_eq!(request.conversation_id, "c1");
        assert_eq!(request.cursor, "cur");
        assert_eq!(request.limit, 20);
        assert!(request.include_removed);
        assert_eq!(request.ext.len(), 1);
        assert_eq!(request.ext.get("members").map(String::as_str), Some("1"));
    }
}
