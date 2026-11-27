//! 会话领域服务 - 包含所有业务逻辑实现

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use chrono::TimeZone;
use flare_im_server_runtime::context::Context;
use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, Result, require_user_id};
use flare_im_transport::common::conversation::{
    generate_ai_conversation_id, generate_broadcast_conversation_id,
    generate_channel_conversation_id, generate_customer_conversation_id,
    generate_group_conversation_id, generate_single_chat_conversation_id,
    generate_system_conversation_id, generate_temp_conversation_id, validate_conversation_id,
};
use flare_proto::common::Message;
use flare_proto::common::message_content::Content;
use tracing::{debug, warn};
use uuid::Uuid;

use crate::domain::model::{
    ConflictResolutionPolicy, Conversation, ConversationDomainConfig, ConversationFilter,
    ConversationLifecycleState, ConversationParticipant, ConversationPolicy, ConversationSort,
    ConversationSummary, ConversationType, ConversationUpdate, ConversationVisibility,
    DevicePresence, DeviceState, MessageSyncResult, NotificationSubscriberPage, SubscriberCursor,
    UserNotificationSettings, UserNotificationSettingsPatch,
};
use crate::domain::repository::{
    ConversationRepository, MessageProvider, NotificationSettingsRepository, PresenceRepository,
    PresenceUpdate,
};

/// 纪元属性名（消息 attributes 的键）的长度上限，字节。
const MAX_EPOCH_ATTRIBUTE_LEN: usize = 128;

/// 面向成员读取里的「本人」：用户态调用者本人；服务与系统调用（扇出、插件资源桥、开放平台）
/// 没有本人，读到的成员行一律不带个人设置。
fn member_read_viewer(ctx: &Context) -> Option<&str> {
    let internal = ctx.actor().is_some_and(|actor| {
        matches!(
            actor.actor_type,
            flare_im_server_runtime::context::ActorType::Service
                | flare_im_server_runtime::context::ActorType::System
        )
    });
    if internal {
        return None;
    }
    ctx.user_id().filter(|user_id| !user_id.trim().is_empty())
}

/// 会话摘要的成员预览也是给本人看的成员行：别人的个人设置不带出去。
fn keep_viewer_settings_in_previews(ctx: &Context, summaries: &mut [ConversationSummary]) {
    let viewer = member_read_viewer(ctx);
    for summary in summaries {
        crate::domain::model::keep_personal_settings_of(&mut summary.member_preview, viewer);
    }
}

/// An explicit single-chat open restores the caller's own hidden row. Reuse
/// the stored identity and attributes; never reopen the other participant.
fn participants_for_ensure(
    existing: &[ConversationParticipant],
    requested: Vec<ConversationParticipant>,
    reopen_user: Option<&str>,
) -> Vec<ConversationParticipant> {
    requested
        .into_iter()
        .filter_map(|participant| {
            match existing
                .iter()
                .find(|old| old.user_id == participant.user_id)
            {
                None => Some(participant),
                Some(old) if reopen_user == Some(old.user_id.as_str()) => Some(old.clone()),
                Some(_) => None,
            }
        })
        .collect()
}

/// 会话领域服务 - 包含所有业务逻辑
///
/// 使用泛型参数以获得更好的性能（静态分发）
/// - CR: ConversationRepository（必需）
/// - PR: PresenceRepository（必需）
/// - MP: MessageProvider（可选）
///
/// 性能优势：
/// - 零开销的静态分发（相比动态分发快 5-10%）
/// - 编译时类型检查
/// - 更好的内联优化
/// - 符合 Rust 2024 原生 async fn in traits 规范
///
/// 为什么使用泛型而不是 dyn Trait：
/// 1. Rust 2024 原生 async fn 不支持 dyn 兼容性
/// 2. 泛型提供零成本抽象，性能更好
/// 3. 类型安全，编译期检查
/// 4. 虽然需要配置层运行时选择实现，但可以通过类型别名简化使用
pub struct ConversationDomainService<CR, PR, MP> {
    conversation_repo: Arc<CR>,
    presence_repo: Arc<PR>,
    message_provider: Option<Arc<MP>>,
    config: ConversationDomainConfig,
}

/// 会话引导输出
pub struct ConversationBootstrapOutput {
    pub summaries: Vec<ConversationSummary>,
    pub recent_messages: Vec<Message>,
    pub cursor_map: HashMap<String, i64>,
    pub devices: Vec<DevicePresence>,
    pub policy: ConversationPolicy,
}

impl<CR: ConversationRepository, PR: PresenceRepository, MP: MessageProvider>
    ConversationDomainService<CR, PR, MP>
{
    pub fn new(
        conversation_repo: Arc<CR>,
        presence_repo: Arc<PR>,
        message_provider: Option<Arc<MP>>,
        config: ConversationDomainConfig,
    ) -> Self {
        Self {
            conversation_repo,
            presence_repo,
            message_provider,
            config,
        }
    }

    /// 会话引导（业务逻辑）。`updated_after_ms > 0` = 存储层增量过滤（0=全量）；
    /// `max_conversations > 0` = 调用方声明的返回上限（受硬上限钳制，0=服务默认保守值）。
    pub async fn bootstrap_conversation(
        &self,
        ctx: &Context,
        client_cursor: HashMap<String, i64>,
        include_recent: bool,
        recent_limit: Option<i32>,
        updated_after_ms: i64,
        max_conversations: i32,
    ) -> Result<ConversationBootstrapOutput> {
        let bootstrap = self
            .conversation_repo
            .load_bootstrap(ctx, &client_cursor, updated_after_ms)
            .await?;

        let mut summaries = bootstrap.summaries;
        let before_filter = summaries.len();
        summaries.retain(|summary| valid_conversation_summary_id(&summary.conversation_id));
        if summaries.len() != before_filter {
            warn!(
                dropped = before_filter - summaries.len(),
                "Dropped invalid conversation summaries during bootstrap"
            );
        }

        // 优化：按优先级排序（未读会话优先，然后按更新时间降序）
        summaries.sort_by(|a, b| {
            // 优先级1：未读数（未读会话优先）
            let a_unread = a.unread_count;
            let b_unread = b.unread_count;
            if a_unread != b_unread {
                return b_unread.cmp(&a_unread); // 未读数多的优先
            }

            // 优先级2：更新时间（最新的优先）
            let a_ts = a.server_cursor_ts.unwrap_or(0);
            let b_ts = b.server_cursor_ts.unwrap_or(0);
            b_ts.cmp(&a_ts)
        });

        // 返回量上限：调用方声明的上限（受硬上限钳制）优先；否则服务默认保守值。
        // 编排层快照分页传高值 → >默认上限 的大账号冷启/列表分页可覆盖全量（旧行为：恒截 top-100，
        // 大账号的其余会话永远不经列表同步下发）。
        const BOOTSTRAP_HARD_MAX_CONVERSATIONS: usize = 5_000;
        let default_cap = self.config.max_bootstrap_conversations.unwrap_or(100);
        let effective_cap = if max_conversations > 0 {
            (max_conversations as usize).min(BOOTSTRAP_HARD_MAX_CONVERSATIONS)
        } else {
            default_cap
        };
        if summaries.len() > effective_cap {
            summaries.truncate(effective_cap);
        }

        // 仅在需要 recent 数据时补充最后一条消息，避免 bootstrap 首屏同步超时。
        if include_recent && let Some(provider) = &self.message_provider {
            // 为每个会话获取最后一条消息（如果有）
            for summary in &mut summaries {
                if summary.last_message_id.is_none() {
                    let visible_after_seq = summary.visible_after_seq.max(0);
                    let max_seq = summary.last_message_seq.unwrap_or_default().max(0);
                    if max_seq > 0 && visible_after_seq >= max_seq {
                        continue;
                    }

                    // 尝试获取最后一条消息信息
                    if let Ok(sync_result) = provider
                        .sync_messages(ctx, &summary.conversation_id, 0, None, 1)
                        .await
                        && let Some(last_msg) = sync_result.messages.first()
                    {
                        summary.last_message_id = Some(last_msg.server_id.clone());

                        let last_message_at = last_msg.created_at;
                        summary.last_message_time = if last_message_at > 0 {
                            chrono::Utc.timestamp_millis_opt(last_message_at).single()
                        } else {
                            None
                        };

                        summary.last_sender_id = Some(last_msg.sender_id.clone());
                        summary.last_message_type = Some(last_msg.message_type() as i32);

                        summary.last_content_type = last_msg.content.as_ref().and_then(|mc| {
                            mc.content.as_ref().map(|c| match c {
                                Content::Text(_) => "text".to_string(),
                                Content::Image(_) => "image".to_string(),
                                Content::Video(_) => "video".to_string(),
                                Content::Audio(_) => "audio".to_string(),
                                Content::File(_) => "file".to_string(),
                                Content::Location(_) => "location".to_string(),
                                Content::Card(_) => "card".to_string(),
                                Content::Sticker(_) => "sticker".to_string(),
                                Content::Emoji(_) => "emoji".to_string(),
                                Content::Quote(_) => "quote".to_string(),
                                Content::LinkCard(_) => "link_card".to_string(),
                                Content::Forward(_) => "forward".to_string(),
                                Content::Thread(_) => "thread".to_string(),
                                Content::AppCard(_) => "app_card".to_string(),
                                Content::RichText(_) => "rich_text".to_string(),
                                Content::ImageGroup(_) => "image_group".to_string(),
                                Content::System(_) => "system".to_string(),
                                Content::Notification(_) => "notification".to_string(),
                                Content::Custom(_) => "custom".to_string(),
                                Content::Placeholder(_) => "placeholder".to_string(),
                            })
                        });
                        summary.last_message_preview = last_message_preview_text(last_msg);

                        // 更新 server_cursor_ts 为最后消息的毫秒时间戳
                        if last_message_at > 0 {
                            summary.server_cursor_ts = Some(last_message_at);
                        }
                    }

                    // 未读数已在 load_bootstrap 中从数据库读取（基于 seq）
                    // 这里不再需要重新计算
                }
            }
        }

        let mut recent_messages = Vec::new();
        if include_recent && let Some(provider) = &self.message_provider {
            let conversation_ids: Vec<String> = summaries
                .iter()
                .map(|s| s.conversation_id.clone())
                .collect();
            if !conversation_ids.is_empty() {
                recent_messages = provider
                    .recent_messages(
                        ctx,
                        &conversation_ids,
                        recent_limit.unwrap_or(self.config.recent_message_limit),
                        &bootstrap.cursor_map,
                    )
                    .await
                    .unwrap_or_default();
            }
        }

        let user_id = require_user_id(ctx)?;
        let devices = self
            .presence_repo
            .list_devices(ctx, &user_id)
            .await
            .unwrap_or_default();
        keep_viewer_settings_in_previews(ctx, &mut summaries);

        Ok(ConversationBootstrapOutput {
            summaries,
            recent_messages,
            cursor_map: bootstrap.cursor_map,
            devices,
            policy: bootstrap.policy,
        })
    }

    /// 列出会话（业务逻辑）
    pub async fn list_conversations(
        &self,
        ctx: &Context,
        cursor: Option<&str>,
        limit: i32,
    ) -> Result<(Vec<ConversationSummary>, Option<String>, bool)> {
        let bootstrap = self
            .conversation_repo
            .load_bootstrap(ctx, &HashMap::new(), 0)
            .await?;

        let mut summaries = bootstrap.summaries;
        let before_filter = summaries.len();
        summaries.retain(|summary| valid_conversation_summary_id(&summary.conversation_id));
        if summaries.len() != before_filter {
            warn!(
                dropped = before_filter - summaries.len(),
                "Dropped invalid conversation summaries during list"
            );
        }
        let (pivot_ts, pivot_id) = parse_cursor(cursor);

        if let Some(ts) = pivot_ts {
            summaries.retain(|summary| match summary.server_cursor_ts {
                Some(summary_ts) if summary_ts < ts => true,
                Some(summary_ts) if summary_ts == ts => summary.conversation_id > pivot_id,
                Some(_) => false,
                None => false,
            });
        }

        let limit = limit.max(1) as usize;
        let has_more = summaries.len() > limit;
        summaries.truncate(limit);

        let next_cursor = summaries.last().and_then(|summary| {
            summary
                .server_cursor_ts
                .map(|ts| format!("{}:{}", ts, summary.conversation_id))
        });
        keep_viewer_settings_in_previews(ctx, &mut summaries);

        Ok((summaries, next_cursor, has_more))
    }

    /// 同步消息（业务逻辑）
    pub async fn sync_messages(
        &self,
        ctx: &Context,
        conversation_id: &str,
        since_ts: i64,
        cursor: Option<&str>,
        limit: i32,
    ) -> Result<MessageSyncResult> {
        let provider = self.message_provider.as_ref().ok_or_else(|| {
            ErrorBuilder::new(
                ErrorCode::ConfigurationError,
                "message provider not configured",
            )
            .build_error()
        })?;
        provider
            .sync_messages(ctx, conversation_id, since_ts, cursor, limit)
            .await
    }

    /// 更新游标（业务逻辑）
    pub async fn update_cursor(
        &self,
        ctx: &Context,
        conversation_id: &str,
        sync_seq: i64,
    ) -> Result<()> {
        self.conversation_repo
            .update_cursor(ctx, conversation_id, sync_seq)
            .await
    }

    /// 更新设备状态（业务逻辑）
    #[allow(clippy::too_many_arguments)]
    pub async fn update_presence(
        &self,
        ctx: &Context,
        device_id: &str,
        platform: Option<String>,
        state: DeviceState,
        conflict_resolution: Option<ConflictResolutionPolicy>,
        notify_conflict: bool,
        conflict_reason: Option<String>,
    ) -> Result<()> {
        let user_id = require_user_id(ctx)?;
        let update = PresenceUpdate {
            user_id: user_id.to_string(),
            device_id: device_id.to_string(),
            device_platform: platform,
            state,
            conflict_resolution,
            notify_conflict,
            conflict_reason,
        };
        self.presence_repo.update_presence(ctx, update).await
    }

    /// 强制会话同步（业务逻辑）
    pub async fn force_conversation_sync(
        &self,
        ctx: &Context,
        conversation_ids: &[String],
        reason: Option<&str>,
    ) -> Result<Vec<String>> {
        if conversation_ids.is_empty() {
            return Ok(Vec::new());
        }

        let bootstrap = self
            .conversation_repo
            .load_bootstrap(ctx, &HashMap::new(), 0)
            .await?;

        let known: HashSet<String> = bootstrap
            .summaries
            .iter()
            .map(|summary| summary.conversation_id.clone())
            .collect();

        let missing: Vec<String> = conversation_ids
            .iter()
            .filter(|conversation_id| !known.contains(*conversation_id))
            .cloned()
            .collect();

        let user_id = require_user_id(ctx)?;
        if missing.is_empty() {
            debug!(
                user_id = %user_id,
                conversations = ?conversation_ids,
                reason = reason.unwrap_or(""),
                "force conversation sync requested"
            );
        } else {
            warn!(
                user_id = %user_id,
                missing = ?missing,
                reason = reason.unwrap_or(""),
                "force conversation sync encountered unknown conversations"
            );
        }

        Ok(missing)
    }

    /// 创建会话（业务逻辑）
    ///
    /// 如果 attributes 中包含 "conversation_id" 且会话不存在，则使用指定的 conversation_id
    /// 否则生成新的 UUID 作为 conversation_id
    ///
    /// 如果会话已存在，则更新参与者，确保所有参与者都在会话中
    #[allow(clippy::too_many_arguments)]
    pub async fn create_conversation(
        &self,
        ctx: &Context,
        conversation_type: ConversationType,
        business_type: String,
        participants: Vec<ConversationParticipant>,
        mut attributes: HashMap<String, String>,
        visibility: ConversationVisibility,
        stored_channel_id: String,
    ) -> Result<Conversation> {
        // 新会话的租户只取上下文：缺租户即拒绝，不再按租户 "0" 建会话、生成系统会话 ID（W12-T）。
        // 仓储写入同样要求上下文租户，这里在读写仓储之前就拒绝。显式的租户 "0" 照常。
        let tenant_id = ctx
            .tenant_id()
            .filter(|tenant_id| !tenant_id.trim().is_empty())
            .ok_or_else(|| {
                ErrorBuilder::new(
                    ErrorCode::InvalidParameter,
                    "tenant required to create a conversation",
                )
                .build_error()
            })?;
        let stored_channel_id = stored_channel_id.trim().to_string();
        let resolved_channel_route_id = match conversation_type {
            ConversationType::Channel => Some(required_route_id(
                &attributes,
                "channel_id",
                Some(&stored_channel_id),
                "channel",
            )?),
            ConversationType::Broadcast => Some(required_route_id(
                &attributes,
                "broadcast_id",
                Some(&stored_channel_id),
                "broadcast",
            )?),
            _ => None,
        };
        let normalized_channel_id = match conversation_type {
            ConversationType::Single => String::new(),
            ConversationType::Channel | ConversationType::Broadcast => {
                resolved_channel_route_id.clone().unwrap_or_default()
            }
            _ => stored_channel_id.clone(),
        };
        // 尝试从 attributes 中提取指定的 conversation_id
        if let Some(requested_conversation_id) = attributes.remove("conversation_id") {
            let requested_conversation_id = requested_conversation_id.trim().to_string();
            if let Err(e) = validate_conversation_id(&requested_conversation_id) {
                return Err(ErrorBuilder::new(
                    ErrorCode::InvalidParameter,
                    format!("invalid conversation_id: {e}"),
                )
                .details(format!("conversation_id={requested_conversation_id}"))
                .build_error());
            }

            // 检查会话是否已存在
            if let Ok(Some(existing_session)) = self
                .conversation_repo
                .get_conversation(ctx, &requested_conversation_id)
                .await
            {
                // 会话已存在，更新参与者（确保所有参与者都在会话中）
                debug!(
                    conversation_id = %requested_conversation_id,
                    participant_count = participants.len(),
                    "Conversation already exists, ensuring all participants are added"
                );

                // 获取需要添加的参与者（不在现有参与者列表中的）
                let reopen_user = if conversation_type == ConversationType::Single
                    && existing_session.conversation_type == ConversationType::Single
                    && existing_session.lifecycle_state == ConversationLifecycleState::Active
                {
                    member_read_viewer(ctx)
                } else {
                    None
                };
                let participants_to_add = participants_for_ensure(
                    &existing_session.participants,
                    participants,
                    reopen_user,
                );

                if !participants_to_add.is_empty() {
                    debug!(
                        conversation_id = %requested_conversation_id,
                        new_participants = participants_to_add.len(),
                        "Adding new participants to existing session"
                    );
                    self.conversation_repo
                        .manage_participants(
                            ctx,
                            &requested_conversation_id,
                            &participants_to_add,
                            &[],
                            &[],
                        )
                        .await?;
                }

                // 返回现有会话
                Ok(existing_session)
            } else {
                // 会话不存在，使用指定的 conversation_id 创建新会话
                debug!(
                    conversation_id = %requested_conversation_id,
                    "Creating new session with provided conversation_id from attributes"
                );
                let session = Conversation {
                    tenant_id: tenant_id.to_string(),
                    conversation_id: requested_conversation_id.clone(),
                    conversation_type,
                    business_type,
                    channel_id: normalized_channel_id,
                    display_name: None,
                    attributes,
                    participants,
                    visibility,
                    lifecycle_state: ConversationLifecycleState::Active,
                    policy: None,
                    created_at: chrono::Utc::now(),
                    updated_at: chrono::Utc::now(),
                };

                self.conversation_repo
                    .create_conversation(ctx, &session)
                    .await?;
                debug!(conversation_id = %requested_conversation_id, "Conversation created with provided conversation_id");
                Ok(session)
            }
        } else {
            // 没有指定 conversation_id，根据会话类型生成
            let conversation_id = match conversation_type {
                ConversationType::Single => {
                    // 单聊：从参与者中提取两个用户ID，使用 generate_single_chat_conversation_id
                    if participants.len() != 2 {
                        return Err(ErrorBuilder::new(
                            ErrorCode::InvalidParameter,
                            format!(
                                "single chat must have exactly 2 participants, got {}",
                                participants.len()
                            ),
                        )
                        .build_error());
                    }
                    let user1 = &participants[0].user_id;
                    let user2 = &participants[1].user_id;
                    generate_single_chat_conversation_id(user1, user2)
                }
                ConversationType::Group => {
                    // 群聊：使用 UUID 作为 group_id，或从 attributes 中获取
                    let group_id = attributes
                        .get("group_id")
                        .cloned()
                        .unwrap_or_else(|| Uuid::new_v4().to_string());
                    generate_group_conversation_id(&group_id)
                }
                ConversationType::Ai => {
                    // AI 助手：从参与者中提取用户ID，ai_scope 从 attributes 或默认值
                    let user_id = participants
                        .first()
                        .map(|p| p.user_id.as_str())
                        .unwrap_or_else(|| ctx.user_id().unwrap_or("unknown"));
                    let ai_scope = attributes
                        .get("ai_scope")
                        .map(|s| s.as_str())
                        .unwrap_or("0");
                    generate_ai_conversation_id(user_id, ai_scope)
                }
                ConversationType::System => {
                    // 系统会话：system_id 从 attributes 或使用 tenant_id
                    let system_id = attributes
                        .get("system_id")
                        .cloned()
                        .unwrap_or_else(|| tenant_id.to_string());
                    let scope = attributes.get("scope").cloned();
                    generate_system_conversation_id(&system_id, scope)
                }
                ConversationType::Customer => {
                    // 客服会话：customer_id 和 channel 从 attributes 获取
                    let customer_id = attributes
                        .get("customer_id")
                        .cloned()
                        .unwrap_or_else(|| Uuid::new_v4().to_string());
                    let channel = attributes
                        .get("channel")
                        .cloned()
                        .unwrap_or_else(|| "0".to_string());
                    generate_customer_conversation_id(&customer_id, &channel)
                }
                ConversationType::Temp => generate_temp_conversation_id(),
                ConversationType::Channel => {
                    let Some(channel_id) = resolved_channel_route_id.as_deref() else {
                        return Err(ErrorBuilder::new(
                            ErrorCode::InvalidParameter,
                            "channel conversation requires channel_id",
                        )
                        .build_error());
                    };
                    generate_channel_conversation_id(channel_id)
                }
                ConversationType::Broadcast => {
                    let Some(broadcast_id) = resolved_channel_route_id.as_deref() else {
                        return Err(ErrorBuilder::new(
                            ErrorCode::InvalidParameter,
                            "broadcast conversation requires broadcast_id",
                        )
                        .build_error());
                    };
                    generate_broadcast_conversation_id(broadcast_id)
                }
                ConversationType::Unspecified => {
                    return Err(ErrorBuilder::new(
                        ErrorCode::InvalidParameter,
                        "conversation_type must be specified",
                    )
                    .build_error());
                }
            };

            let session = Conversation {
                tenant_id: tenant_id.to_string(),
                conversation_id: conversation_id.clone(),
                conversation_type,
                business_type,
                channel_id: normalized_channel_id,
                display_name: None,
                attributes,
                participants,
                visibility,
                lifecycle_state: ConversationLifecycleState::Active,
                policy: None,
                created_at: chrono::Utc::now(),
                updated_at: chrono::Utc::now(),
            };

            self.conversation_repo
                .create_conversation(ctx, &session)
                .await?;
            debug!(
                conversation_id = %conversation_id,
                "Conversation created with generated conversation_id"
            );
            Ok(session)
        }
    }

    /// 获取会话（业务逻辑）
    pub async fn get_conversation(
        &self,
        ctx: &Context,
        conversation_id: &str,
    ) -> Result<Option<Conversation>> {
        self.conversation_repo
            .get_conversation(ctx, conversation_id)
            .await
    }

    /// 更新会话（业务逻辑）
    pub async fn update_conversation(
        &self,
        ctx: &Context,
        conversation_id: &str,
        display_name: Option<String>,
        attributes: Option<HashMap<String, String>>,
        visibility: Option<ConversationVisibility>,
        lifecycle_state: Option<ConversationLifecycleState>,
    ) -> Result<Conversation> {
        self.conversation_repo
            .update_conversation(
                ctx,
                conversation_id,
                &ConversationUpdate {
                    display_name,
                    attributes,
                    visibility,
                    lifecycle_state,
                },
            )
            .await?;
        let conversation = self
            .conversation_repo
            .get_conversation(ctx, conversation_id)
            .await?
            .ok_or_else(|| {
                ErrorBuilder::new(ErrorCode::MessageNotFound, "conversation not found")
                    .details(format!("conversation_id={}", conversation_id))
                    .build_error()
            })?;

        debug!(conversation_id = %conversation_id, "Conversation updated");
        Ok(conversation)
    }

    /// 删除会话（业务逻辑）
    pub async fn delete_conversation(
        &self,
        ctx: &Context,
        conversation_id: &str,
        hard_delete: bool,
    ) -> Result<()> {
        self.conversation_repo
            .delete_conversation(ctx, conversation_id, hard_delete)
            .await?;
        debug!(conversation_id = %conversation_id, hard_delete = hard_delete, "Conversation deleted");
        Ok(())
    }

    /// 清除会话早于某服务端时刻的历史（业务逻辑）
    ///
    /// 边界是调用方给的服务端时间（Unix 毫秒），必须为正：0 或负值在旧协议里表示「没给」，
    /// 若当成「删到 1970 年」会静默成为空操作，调用方会误以为已经清过。
    pub async fn purge_history_before(
        &self,
        ctx: &Context,
        conversation_id: &str,
        before_ms: i64,
    ) -> Result<crate::domain::model::ConversationHistoryPurge> {
        self.purge_history(ctx, conversation_id, before_ms, "", 0)
            .await
    }

    pub async fn clear_history_for_everyone(
        &self,
        ctx: &Context,
        conversation_id: &str,
        through_seq: u64,
    ) -> Result<u64> {
        if conversation_id.trim().is_empty() {
            return Err(ErrorBuilder::new(
                ErrorCode::InvalidParameter,
                "conversation_id is required",
            )
            .build_error());
        }
        let through_seq = i64::try_from(through_seq)
            .ok()
            .filter(|seq| *seq > 0)
            .ok_or_else(|| {
                ErrorBuilder::new(
                    ErrorCode::InvalidParameter,
                    "through_seq must be a positive conversation seq",
                )
                .build_error()
            })?;
        self.conversation_repo
            .clear_history_for_everyone(ctx, conversation_id, through_seq)
            .await
    }

    /// 清除会话历史（业务逻辑），可带纪元围栏。
    ///
    /// `before_epoch == 0`：只按时间边界，`before_ms` 必须为正，`epoch_attribute` 必须为空。
    /// `before_epoch > 0`：消息 attributes 里 `epoch_attribute` 是非负整数的，纪元小于
    /// `before_epoch` 才删，与时间无关；其余消息回落到 `before_ms`，此时 `before_ms` 可以为 0
    /// （这类消息一条不删）。负的纪元或时间一律是参数错误。
    pub async fn purge_history(
        &self,
        ctx: &Context,
        conversation_id: &str,
        before_ms: i64,
        epoch_attribute: &str,
        before_epoch: i64,
    ) -> Result<crate::domain::model::ConversationHistoryPurge> {
        let invalid =
            |message: &str| ErrorBuilder::new(ErrorCode::InvalidParameter, message).build_error();
        if before_epoch < 0 {
            return Err(invalid("before_epoch must not be negative"));
        }
        let epoch_attribute = epoch_attribute.trim();
        let epoch_fence = if before_epoch == 0 {
            if !epoch_attribute.is_empty() {
                return Err(invalid("epoch_attribute requires a positive before_epoch"));
            }
            if before_ms <= 0 {
                return Err(invalid(
                    "before_ms must be a positive server timestamp in milliseconds",
                ));
            }
            None
        } else {
            if epoch_attribute.is_empty() || epoch_attribute.len() > MAX_EPOCH_ATTRIBUTE_LEN {
                return Err(invalid(
                    "epoch_attribute is required with before_epoch and at most 128 bytes",
                ));
            }
            if before_ms < 0 {
                return Err(invalid("before_ms must not be negative"));
            }
            Some(crate::domain::model::HistoryEpochFence {
                attribute: epoch_attribute.to_string(),
                before_epoch,
            })
        };
        let before = if before_ms == 0 {
            None
        } else {
            Some(
                chrono::Utc
                    .timestamp_millis_opt(before_ms)
                    .single()
                    .ok_or_else(|| invalid("before_ms is out of range"))?,
            )
        };
        self.conversation_repo
            .purge_history(
                ctx,
                conversation_id,
                &crate::domain::model::HistoryPurgeBoundary {
                    before,
                    epoch_fence,
                },
            )
            .await
    }

    /// 管理参与者（业务逻辑）
    pub async fn manage_participants(
        &self,
        ctx: &Context,
        conversation_id: &str,
        to_add: Vec<ConversationParticipant>,
        to_remove: Vec<String>,
        role_updates: Vec<(String, Vec<String>)>,
    ) -> Result<Vec<ConversationParticipant>> {
        let mut participants = self
            .conversation_repo
            .manage_participants(ctx, conversation_id, &to_add, &to_remove, &role_updates)
            .await?;
        crate::domain::model::keep_personal_settings_of(&mut participants, member_read_viewer(ctx));
        debug!(
            conversation_id = %conversation_id,
            added = to_add.len(),
            removed = to_remove.len(),
            role_updates = role_updates.len(),
            "Participants managed"
        );
        Ok(participants)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn list_conversation_participants(
        &self,
        ctx: &Context,
        conversation_id: &str,
        cursor: Option<&str>,
        limit: i32,
        include_removed: bool,
        skip_metadata: bool,
        scope: crate::domain::model::ParticipantScope,
    ) -> Result<crate::domain::model::ConversationParticipantsPage> {
        let mut page = self
            .conversation_repo
            .list_conversation_participants(
                ctx,
                conversation_id,
                cursor,
                limit,
                include_removed,
                skip_metadata,
                scope,
            )
            .await?;
        // 成员名单是给成员看的：别人的免打扰、置顶不在里面。在席口径是投递读取（离线推送要按
        // 每个人的免打扰判定），保持原样，只有内部服务这样读。
        if scope == crate::domain::model::ParticipantScope::Members {
            crate::domain::model::keep_personal_settings_of(
                &mut page.participants,
                member_read_viewer(ctx),
            );
        }
        Ok(page)
    }

    /// 会话里 `user_ids` 中的成员（未退出；隐藏了会话的也算，一次主键查找）。
    pub async fn find_conversation_members(
        &self,
        ctx: &Context,
        conversation_id: &str,
        user_ids: &[String],
    ) -> Result<Vec<ConversationParticipant>> {
        let mut members = self
            .conversation_repo
            .find_conversation_members(ctx, conversation_id, user_ids)
            .await?;
        crate::domain::model::keep_personal_settings_of(&mut members, member_read_viewer(ctx));
        Ok(members)
    }

    /// `user_id` 在 `since` 之后有新未读消息的在席会话，从新到旧，至多 `limit` 个。按用户读，
    /// 不看调用上下文里的用户：调用方是 Cell 内服务，身份在接口层核对。
    pub async fn list_recent_unread_conversations(
        &self,
        ctx: &Context,
        user_id: &str,
        since: chrono::DateTime<chrono::Utc>,
        limit: usize,
    ) -> Result<Vec<crate::domain::model::RecentUnreadConversation>> {
        self.conversation_repo
            .list_recent_unread_conversations(ctx, user_id, since, limit)
            .await
    }

    /// 消息被撤回或对全会话删除后，重算还没读到它的成员的未读（只会变少，可重复）。
    pub async fn retract_message_unread(
        &self,
        ctx: &Context,
        conversation_id: &str,
        server_msg_id: &str,
    ) -> Result<()> {
        self.conversation_repo
            .retract_message_unread(ctx, conversation_id, server_msg_id)
            .await
    }

    /// The caller (the context's user) must be a member of `conversation_id` (not left; hiding the
    /// conversation does not matter); otherwise the conversation is answered as not found, the
    /// same as one that does not exist.
    async fn require_member_caller(&self, ctx: &Context, conversation_id: &str) -> Result<String> {
        let caller = require_user_id(ctx)?;
        let seated = self
            .conversation_repo
            .find_conversation_members(ctx, conversation_id, std::slice::from_ref(&caller))
            .await?;
        if !seated.iter().any(|member| member.user_id == caller) {
            return Err(
                ErrorBuilder::new(ErrorCode::MessageNotFound, "conversation not found")
                    .build_error(),
            );
        }
        Ok(caller)
    }

    /// The read watermarks of a group's members other than `caller`, or `None` when receipts are
    /// unavailable: not a group, or more than [`READ_RECEIPT_MEMBER_LIMIT`] members (found
    /// by reading at most one row past the limit).
    ///
    /// [`READ_RECEIPT_MEMBER_LIMIT`]: crate::domain::model::read_receipt::READ_RECEIPT_MEMBER_LIMIT
    async fn group_read_watermarks(
        &self,
        ctx: &Context,
        conversation_id: &str,
        caller: &str,
    ) -> Result<Option<crate::domain::model::read_receipt::ReadWatermarks>> {
        use crate::domain::model::read_receipt::{READ_RECEIPT_MEMBER_LIMIT, ReadWatermarks};
        if !flare_im_transport::common::conversation::is_group_chat_conversation(conversation_id) {
            return Ok(None);
        }
        let members = self
            .conversation_repo
            .list_member_read_positions(ctx, conversation_id, READ_RECEIPT_MEMBER_LIMIT + 1)
            .await?;
        if members.len() > READ_RECEIPT_MEMBER_LIMIT {
            return Ok(None);
        }
        Ok(Some(ReadWatermarks::without_sender(members, caller)))
    }

    /// Read summaries of the caller's own messages among `server_msg_ids` in a group (see
    /// [`crate::domain::model::read_receipt`]). Messages the caller did not send, recalled or
    /// deleted ones and ids of other conversations are left out: a page mixes senders, and only a
    /// message's sender sees who read it.
    pub async fn message_read_summaries(
        &self,
        ctx: &Context,
        conversation_id: &str,
        server_msg_ids: &[String],
    ) -> Result<crate::domain::model::MessageReadSummaries> {
        use crate::domain::model::{MessageReadSummaries, MessageReadSummary};
        let caller = self.require_member_caller(ctx, conversation_id).await?;
        let Some(watermarks) = self
            .group_read_watermarks(ctx, conversation_id, &caller)
            .await?
        else {
            return Ok(MessageReadSummaries::default());
        };
        let messages = self
            .conversation_repo
            .find_receipt_messages(ctx, conversation_id, server_msg_ids)
            .await?;
        let mut summaries: Vec<MessageReadSummary> = messages
            .iter()
            .filter(|message| message.has_receipts_for(&caller))
            .map(|message| MessageReadSummary {
                server_msg_id: message.server_id.clone(),
                counts: watermarks.counts(message.seq),
            })
            .collect();
        // Request order, so a client can zip the answer with its page.
        summaries.sort_by_key(|summary| {
            server_msg_ids
                .iter()
                .position(|id| *id == summary.server_msg_id)
        });
        summaries.dedup_by(|a, b| a.server_msg_id == b.server_msg_id);
        Ok(MessageReadSummaries {
            available: true,
            summaries,
        })
    }

    /// One page of the members who have (`Read`) or have not (`Unread`) read the caller's message
    /// `server_msg_id` in a group. Only the message's sender may ask. Another sender's message is
    /// answered exactly as one that is not in the conversation, recalled or deleted: not found.
    /// A refusal of its own would tell a member who joined later, and cannot see the history,
    /// that an id names a message from before they joined.
    pub async fn message_readers(
        &self,
        ctx: &Context,
        conversation_id: &str,
        server_msg_id: &str,
        state: crate::domain::model::ReaderState,
        cursor: &str,
        limit: usize,
    ) -> Result<crate::domain::model::MessageReaderPage> {
        use crate::domain::model::MessageReaderPage;
        let caller = self.require_member_caller(ctx, conversation_id).await?;
        let message = self
            .conversation_repo
            .find_receipt_messages(ctx, conversation_id, &[server_msg_id.to_string()])
            .await?
            .into_iter()
            .find(|message| message.server_id == server_msg_id)
            .filter(|message| message.has_receipts_for(&caller))
            .ok_or_else(|| {
                ErrorBuilder::new(ErrorCode::MessageNotFound, "message not found").build_error()
            })?;
        let Some(watermarks) = self
            .group_read_watermarks(ctx, conversation_id, &caller)
            .await?
        else {
            return Ok(MessageReaderPage::default());
        };
        let (user_ids, next_cursor, has_more) = watermarks.page(message.seq, state, cursor, limit);
        Ok(MessageReaderPage {
            available: true,
            counts: Some(watermarks.counts(message.seq)),
            user_ids,
            next_cursor,
            has_more,
        })
    }

    /// 标记会话为已读（业务逻辑）
    ///
    /// 更新用户的 last_read_msg_seq，并重新计算未读数
    pub async fn mark_as_read(&self, ctx: &Context, conversation_id: &str, seq: i64) -> Result<()> {
        if seq <= 0 {
            return Err(ErrorBuilder::new(
                ErrorCode::InvalidParameter,
                "read_seq must be greater than 0",
            )
            .details(format!("conversation_id={conversation_id}, read_seq={seq}"))
            .build_error());
        }
        let user_id = ctx.user_id().unwrap_or("0");
        self.conversation_repo
            .mark_as_read(ctx, conversation_id, seq)
            .await?;
        debug!(
            user_id = %user_id,
            conversation_id = %conversation_id,
            seq,
            "Marked messages as read"
        );
        Ok(())
    }

    pub async fn update_user_settings(
        &self,
        ctx: &Context,
        patch: &crate::domain::model::UpdateConversationUserSettingsPatch,
    ) -> Result<crate::domain::model::ConversationUserSettings> {
        self.conversation_repo
            .update_user_settings(ctx, patch)
            .await
    }

    /// 应用消息事件（写时维护未读计数）。
    pub async fn apply_message_event(
        &self,
        ctx: &Context,
        conversation_id: &str,
        sender_id: &str,
        seq: i64,
        status: i32,
    ) -> Result<()> {
        self.conversation_repo
            .apply_message_event(ctx, conversation_id, sender_id, seq, status)
            .await
    }

    pub async fn get_unread_count(&self, ctx: &Context, conversation_id: &str) -> Result<i32> {
        self.conversation_repo
            .get_unread_count(ctx, conversation_id)
            .await
    }

    /// 搜索会话（业务逻辑）
    pub async fn search_conversations(
        &self,
        ctx: &Context,
        filters: Vec<ConversationFilter>,
        sort: Vec<ConversationSort>,
        limit: usize,
        offset: usize,
    ) -> Result<(Vec<ConversationSummary>, usize)> {
        let (mut summaries, total) = self
            .conversation_repo
            .search_conversations(ctx, &filters, &sort, limit, offset)
            .await?;
        let before_filter = summaries.len();
        summaries.retain(|summary| valid_conversation_summary_id(&summary.conversation_id));
        if summaries.len() != before_filter {
            warn!(
                dropped = before_filter - summaries.len(),
                "Dropped invalid conversation summaries during search"
            );
        }
        keep_viewer_settings_in_previews(ctx, &mut summaries);
        Ok((summaries, total))
    }
}

/// 用户级通知设置与会话通知订阅者。只有同时实现了 [`NotificationSettingsRepository`] 的仓储
/// 才有这些能力（Redis 仓储没有）。
impl<CR, PR, MP> ConversationDomainService<CR, PR, MP>
where
    CR: ConversationRepository + NotificationSettingsRepository,
    PR: PresenceRepository,
    MP: MessageProvider,
{
    /// `user_id` 的用户级通知设置；从没设置过时是默认值（版本 0）。
    pub async fn get_user_notification_settings(
        &self,
        ctx: &Context,
        user_id: &str,
    ) -> Result<UserNotificationSettings> {
        Ok(self
            .conversation_repo
            .get_user_notification_settings(ctx, user_id)
            .await?
            .unwrap_or_default())
    }

    /// 按补丁更新 `user_id` 的用户级通知设置，返回写入后的设置。补丁至少改一项（构造时已校验，
    /// 这里再挡一次空补丁，免得一次空写也把版本加一）。
    pub async fn update_user_notification_settings(
        &self,
        ctx: &Context,
        user_id: &str,
        patch: &UserNotificationSettingsPatch,
    ) -> Result<UserNotificationSettings> {
        if patch.is_empty() {
            return Err(ErrorBuilder::new(
                ErrorCode::InvalidParameter,
                "at least one notification setting is required",
            )
            .build_error());
        }
        let settings = self
            .conversation_repo
            .update_user_notification_settings(ctx, user_id, patch)
            .await?;
        debug!(
            user_id = %user_id,
            settings_version = settings.settings_version,
            "User notification settings updated"
        );
        Ok(settings)
    }

    /// 一批用户的用户级通知设置，按请求顺序一一对应；没设置过的用户是默认值。
    pub async fn batch_get_user_notification_settings(
        &self,
        ctx: &Context,
        user_ids: &[String],
    ) -> Result<Vec<(String, UserNotificationSettings)>> {
        let mut stored: HashMap<String, UserNotificationSettings> = self
            .conversation_repo
            .batch_get_user_notification_settings(ctx, user_ids)
            .await?
            .into_iter()
            .collect();
        Ok(user_ids
            .iter()
            .map(|user_id| {
                let settings = stored.remove(user_id).unwrap_or_default();
                (user_id.clone(), settings)
            })
            .collect())
    }

    /// 会话通知订阅者的一页：从 `cursor` 之后取，页大小与总上限取小，多取一行判断后面还有没有。
    pub async fn list_notification_subscribers(
        &self,
        ctx: &Context,
        conversation_id: &str,
        cursor: &SubscriberCursor,
        page_size: usize,
    ) -> Result<NotificationSubscriberPage> {
        let limit = cursor.page_limit(page_size);
        if limit == 0 {
            return Ok(NotificationSubscriberPage::default());
        }
        let fetched = self
            .conversation_repo
            .list_notification_subscribers(
                ctx,
                conversation_id,
                cursor.after_user_id.as_deref(),
                limit + 1,
            )
            .await?;
        Ok(NotificationSubscriberPage::from_fetched(
            cursor, limit, fetched,
        ))
    }
}

fn valid_conversation_summary_id(conversation_id: &str) -> bool {
    !conversation_id.trim().is_empty()
}

fn last_message_preview_text(message: &Message) -> Option<String> {
    if let Some(preview) = message
        .attributes
        .get("text_preview")
        .map(String::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        return Some(preview.to_string());
    }

    // 与 sync-orchestrator / 会话摘要读时补全一致:文本取正文,媒体/卡片等取占位标签。
    let preview = match message.content.as_ref()?.content.as_ref()? {
        Content::Text(text) => {
            let t = text.text.trim();
            return (!t.is_empty()).then(|| t.to_string());
        }
        Content::RichText(_) => "[富文本]",
        Content::Image(_) | Content::ImageGroup(_) => "[图片]",
        Content::Video(_) => "[视频]",
        Content::Audio(_) => "[语音]",
        Content::File(_) => "[文件]",
        Content::Location(_) => "[位置]",
        Content::Sticker(_) | Content::Emoji(_) => "[表情]",
        Content::Card(_) | Content::AppCard(_) | Content::LinkCard(_) => "[卡片]",
        Content::Quote(_) => "[引用]",
        Content::Forward(_) => "[转发]",
        Content::Notification(_) | Content::System(_) => "[系统消息]",
        _ => "[消息]",
    };
    Some(preview.to_string())
}

fn required_route_id(
    attributes: &HashMap<String, String>,
    attribute_key: &'static str,
    fallback: Option<&str>,
    label: &'static str,
) -> Result<String> {
    let value = attributes
        .get(attribute_key)
        .map(String::as_str)
        .or(fallback)
        .map(str::trim)
        .unwrap_or_default();
    if value.is_empty() {
        return Err(ErrorBuilder::new(
            ErrorCode::InvalidParameter,
            format!("{label} conversation requires {attribute_key}"),
        )
        .build_error());
    }
    Ok(value.to_string())
}

fn parse_cursor(cursor: Option<&str>) -> (Option<i64>, String) {
    if let Some(cursor) = cursor
        && let Some((ts, id)) = cursor.split_once(':')
        && let Ok(parsed) = ts.parse::<i64>()
    {
        return (Some(parsed), id.to_string());
    }
    (None, String::new())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::{participants_for_ensure, required_route_id, valid_conversation_summary_id};
    use crate::domain::model::ConversationParticipant;

    fn participant(id: &str) -> ConversationParticipant {
        ConversationParticipant {
            user_id: id.into(),
            roles: vec!["member".into()],
            muted: false,
            pinned: false,
            attributes: HashMap::new(),
            visible_from_seq: 0,
            mention_only: false,
        }
    }

    #[test]
    fn reopening_restores_only_the_caller_with_its_stored_identity() {
        let mut alice = participant("alice");
        alice.roles = vec!["owner".into()];
        alice.visible_from_seq = 42;
        alice.attributes.insert("retain".into(), "value".into());
        let existing = vec![alice, participant("bob")];
        let requested = vec![participant("alice"), participant("bob")];
        let result = participants_for_ensure(&existing, requested.clone(), Some("alice"));
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].user_id, "alice");
        assert_eq!(result[0].roles, ["owner"]);
        assert_eq!(result[0].visible_from_seq, 42);
        assert_eq!(result[0].attributes["retain"], "value");
        assert!(participants_for_ensure(&existing, requested.clone(), None).is_empty());
        assert!(participants_for_ensure(&existing, requested, Some("outsider")).is_empty());
    }

    #[test]
    fn conversation_summary_id_must_be_non_blank() {
        assert!(!valid_conversation_summary_id(""));
        assert!(!valid_conversation_summary_id("   "));
        assert!(valid_conversation_summary_id("single:u1:u2"));
    }

    #[test]
    fn channel_route_id_is_required_and_trimmed() {
        let mut attributes = HashMap::new();
        attributes.insert("channel_id".to_string(), "  channel-1  ".to_string());

        assert_eq!(
            required_route_id(&attributes, "channel_id", None, "channel").unwrap(),
            "channel-1"
        );
        assert_eq!(
            required_route_id(&HashMap::new(), "channel_id", Some(" stored "), "channel").unwrap(),
            "stored"
        );
        assert!(required_route_id(&HashMap::new(), "channel_id", None, "channel").is_err());
    }
}
