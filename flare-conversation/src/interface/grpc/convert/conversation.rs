//! 会话聚合的 wire 转换：入站请求 → 生命周期命令与会话查询，出站会话、摘要、详情、设备、策略。

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use flare_im_core_protocol_grpc::conversation::Conversation as ProtoConversation;
use flare_im_core_protocol_grpc::conversation::{
    ConversationBootstrapRequest, ConversationPolicy as ProtoConversationPolicy,
    CreateConversationRequest, DeleteConversationRequest, DevicePresence as ProtoDevicePresence,
    ForceConversationSyncRequest, GetConversationDetailRequest, ListConversationsRequest,
    ListRecentUnreadConversationsRequest, PurgeConversationHistoryRequest,
    RecentUnreadConversation as ProtoRecentUnreadConversation, SearchConversationsRequest,
    UpdateConversationRequest,
};
use flare_im_core_protocol_grpc_types::common::ConversationDetail as ProtoConversationDetail;
use flare_im_core_protocol_grpc_types::common::ConversationSummary as ProtoConversationSummary;
use prost_types::Timestamp;

use crate::application::commands::{
    CreateConversationCommand, DeleteConversationCommand, ForceConversationSyncCommand,
    PurgeConversationHistoryCommand, UpdateConversationCommand,
};
use crate::application::queries::{
    ConversationBootstrapQuery, GetConversationDetailQuery, ListConversationsQuery,
    ListRecentUnreadConversationsQuery, SearchConversationsQuery,
};
use crate::domain::{
    Conversation, ConversationLifecycleState, ConversationPolicy, ConversationSummary,
    ConversationType, ConversationVisibility, DevicePresence, RecentUnreadConversation,
};

/// 空串即「没给」。
pub(in crate::interface::grpc) fn non_empty(value: String) -> Option<String> {
    (!value.is_empty()).then_some(value)
}

impl From<CreateConversationRequest> for CreateConversationCommand {
    /// `attributes["conversation_id"]` 是调用方指定的会话 ID，拿出来单列，不落进属性。
    fn from(req: CreateConversationRequest) -> Self {
        let mut attributes = req.attributes;
        let conversation_id = attributes.remove("conversation_id");
        Self {
            conversation_type: ConversationType::from_int(req.conversation_type),
            business_type: req.business_type,
            participants: req.participants.into_iter().map(Into::into).collect(),
            attributes,
            visibility: ConversationVisibility::from_code(req.visibility),
            channel_id: req.channel_id,
            conversation_id,
            external_key: non_empty(req.external_key),
        }
    }
}

impl From<UpdateConversationRequest> for UpdateConversationCommand {
    /// 空值与 0 都是「不改」。
    fn from(req: UpdateConversationRequest) -> Self {
        Self {
            conversation_id: req.conversation_id,
            display_name: non_empty(req.display_name),
            attributes: (!req.attributes.is_empty()).then_some(req.attributes),
            visibility: (req.visibility != 0)
                .then(|| ConversationVisibility::from_code(req.visibility)),
            lifecycle_state: (req.lifecycle_state != 0)
                .then(|| ConversationLifecycleState::from_code(req.lifecycle_state)),
        }
    }
}

impl From<DeleteConversationRequest> for DeleteConversationCommand {
    fn from(req: DeleteConversationRequest) -> Self {
        Self {
            conversation_id: req.conversation_id,
            hard_delete: req.hard_delete,
        }
    }
}

impl From<PurgeConversationHistoryRequest> for PurgeConversationHistoryCommand {
    fn from(req: PurgeConversationHistoryRequest) -> Self {
        Self {
            conversation_id: req.conversation_id,
            before_ms: req.before_ms,
            epoch_attribute: req.epoch_attribute,
            before_epoch: req.before_epoch,
        }
    }
}

impl From<ForceConversationSyncRequest> for ForceConversationSyncCommand {
    fn from(req: ForceConversationSyncRequest) -> Self {
        Self {
            conversation_ids: req.conversation_ids,
            reason: non_empty(req.reason),
        }
    }
}

impl From<ListConversationsRequest> for ListConversationsQuery {
    fn from(req: ListConversationsRequest) -> Self {
        Self {
            cursor: non_empty(req.cursor),
            limit: req.limit,
        }
    }
}

impl From<ConversationBootstrapRequest> for ConversationBootstrapQuery {
    fn from(req: ConversationBootstrapRequest) -> Self {
        Self {
            client_cursor: req.client_cursor_map,
            include_recent: req.include_recent_messages,
            recent_limit: (req.recent_message_limit > 0).then_some(req.recent_message_limit),
            updated_after_ms: req.updated_after_ms.max(0),
            max_conversations: req.max_conversations.max(0),
        }
    }
}

impl From<GetConversationDetailRequest> for GetConversationDetailQuery {
    fn from(req: GetConversationDetailRequest) -> Self {
        Self {
            conversation_id: req.conversation_id,
        }
    }
}

impl From<SearchConversationsRequest> for SearchConversationsQuery {
    fn from(req: SearchConversationsRequest) -> Self {
        let pagination = req.pagination.as_ref();
        Self::page(
            pagination.map(|p| p.limit),
            pagination.map(|p| p.cursor.as_str()),
        )
    }
}

impl From<ListRecentUnreadConversationsRequest> for ListRecentUnreadConversationsQuery {
    fn from(req: ListRecentUnreadConversationsRequest) -> Self {
        Self {
            user_id: req.user_id,
            since_ms: req.since,
            limit: req.limit,
        }
    }
}

impl From<RecentUnreadConversation> for ProtoRecentUnreadConversation {
    fn from(conversation: RecentUnreadConversation) -> Self {
        Self {
            conversation_id: conversation.conversation_id,
            last_message_seq: u64::try_from(conversation.last_message_seq).unwrap_or_default(),
            last_message_id: conversation.last_message_id,
            last_message_time: conversation.last_message_time.timestamp_millis(),
            last_sender_id: conversation.last_sender_id,
            unread_count: u32::try_from(conversation.unread_count).unwrap_or_default(),
        }
    }
}

/// 搜索结果的分页信息：游标是下一页的十进制偏移。
pub(in crate::interface::grpc) fn search_pagination(
    query: &SearchConversationsQuery,
    total: usize,
) -> flare_im_core_protocol_grpc_types::common::Pagination {
    flare_im_core_protocol_grpc_types::common::Pagination {
        cursor: query.offset.saturating_add(query.limit).to_string(),
        limit: i32::try_from(query.limit).unwrap_or(i32::MAX),
        has_more: query.offset.saturating_add(query.limit) < total,
        previous_cursor: String::new(),
        total_size: i64::try_from(total).unwrap_or(i64::MAX),
    }
}

impl From<ConversationSummary> for ProtoConversationSummary {
    fn from(summary: ConversationSummary) -> Self {
        let last_message_time = summary
            .last_message_time
            .as_ref()
            .map(|dt| dt.timestamp_millis());
        // Sync 编排器用 `updated_at` 做会话列表排序与增量游标过滤，必须与「会话/成员变更时间」一致。
        // 仅填 last_message_time 会导致无最近消息预览时为空 → ts=0，增量同步在客户端游标非零时会误过滤掉整行。
        let updated_at_for_sync = last_message_time.max(summary.server_cursor_ts);

        // 单聊同样下发 member_preview（恒 2 人）：客户端靠它解析对端，
        // 因为单聊行的 channel_id / display_name 在库里恒为空。清空会让端上标题退化成「会话」。
        let member_preview = summary.member_preview.into_iter().map(Into::into).collect();

        let max_seq = u64::try_from(summary.last_message_seq.unwrap_or(0)).unwrap_or(0);
        let visible_after_seq = u64::try_from(summary.visible_after_seq).unwrap_or(0);
        let unread_count = if visible_after_seq > 0 && max_seq <= visible_after_seq {
            0
        } else {
            u32::try_from(summary.unread_count).unwrap_or(0)
        };
        // 名字字段只放名字。单聊没有会话名时下发空串：`channel_id` 是对端账号，不是名字，
        // 端上按 member_preview 解析出对端后再取对方的名字。
        let display_name = summary
            .display_name
            .clone()
            .filter(|name| !name.trim().is_empty())
            .unwrap_or_default();

        Self {
            conversation_id: summary.conversation_id,
            conversation_type: summary.conversation_type.as_str().to_string(),
            display_name,
            avatar_url: String::new(),
            last_message: Some(flare_im_core_protocol_grpc_types::common::MessagePreview {
                message_id: summary.last_message_id.unwrap_or_default(),
                sender_id: summary.last_sender_id.unwrap_or_default(),
                r#type: summary.last_message_type.unwrap_or_default(),
                text: summary.last_message_preview.unwrap_or_default(),
                created_at: last_message_time.unwrap_or_default(),
            }),
            unread_count,
            max_conversation_seq: max_seq,
            last_read_seq: u64::try_from(summary.last_read_seq)
                .unwrap_or(0)
                .max(visible_after_seq),
            is_muted: summary.is_muted,
            is_mention_only: Some(summary.is_mention_only),
            notify_all: Some(summary.notify_all),
            is_pinned: summary.is_pinned,
            mute_until: None,
            is_archived: summary.is_archived,
            user_settings_version: summary.settings_version,
            draft: summary.draft.clone().unwrap_or_default(),
            visible_after_conversation_seq: visible_after_seq,
            updated_at: updated_at_for_sync.unwrap_or_default(),
            created_at: 0,
            labels: Vec::new(),
            member_count: summary
                .metadata
                .get("member_count")
                .and_then(|v| v.parse::<i32>().ok())
                .unwrap_or(0),
            channel_id: summary.channel_id,
            participant_version: summary.participant_version,
            member_preview,
            attributes: summary.metadata,
        }
    }
}

impl From<DevicePresence> for ProtoDevicePresence {
    fn from(device: DevicePresence) -> Self {
        Self {
            device_id: device.device_id,
            device_platform: device.device_platform.unwrap_or_default(),
            state: device.state.code(),
            last_seen_at: device.last_seen_at.map(timestamp_from_datetime),
        }
    }
}

impl From<ConversationPolicy> for ProtoConversationPolicy {
    fn from(policy: ConversationPolicy) -> Self {
        Self {
            conflict_resolution: policy.conflict_resolution.code(),
            max_devices: policy.max_devices,
            allow_anonymous: policy.allow_anonymous,
            allow_history_sync: policy.allow_history_sync,
            metadata: policy.metadata,
        }
    }
}

impl From<ConversationPolicy> for flare_im_core_protocol_grpc_types::common::ConversationPolicy {
    fn from(policy: ConversationPolicy) -> Self {
        Self {
            conflict_resolution: policy.conflict_resolution.code(),
            max_devices: policy.max_devices,
            allow_anonymous: policy.allow_anonymous,
            allow_history_sync: policy.allow_history_sync,
            attributes: policy.metadata,
            allow_message_search: false,
            allow_file_transfer: true,
        }
    }
}

fn timestamp_from_datetime(dt: DateTime<Utc>) -> Timestamp {
    Timestamp {
        seconds: dt.timestamp(),
        nanos: i32::try_from(dt.timestamp_subsec_nanos()).unwrap_or(0),
    }
}

/// 领域 `Conversation` → `common.ConversationDetail`（读接口 `GetConversationDetail`）
impl From<Conversation> for ProtoConversationDetail {
    fn from(conversation: Conversation) -> Self {
        let attrs: &HashMap<String, String> = &conversation.attributes;
        let display_name = conversation
            .display_name
            .clone()
            .or_else(|| attrs.get("display_name").cloned())
            .unwrap_or_default();
        let text = |key: &str| attrs.get(key).cloned().unwrap_or_default();
        let avatar_url = text("avatar_url");
        let description = text("description");
        let announcement = text("announcement");
        let announcement_updated_by = text("announcement_updated_by");
        let announcement_updated_at = attrs
            .get("announcement_updated_at")
            .and_then(|s| s.parse::<i64>().ok());

        let member_count = i32::try_from(conversation.participants.len()).unwrap_or(i32::MAX);
        let channel_id = conversation.channel_id.clone();

        Self {
            conversation_id: conversation.conversation_id,
            conversation_type: conversation.conversation_type.as_str().to_string(),
            display_name,
            avatar_url,
            description,
            announcement,
            announcement_updated_at,
            announcement_updated_by,
            visibility: conversation.visibility.code(),
            lifecycle_state: conversation.lifecycle_state.code(),
            policy: conversation.policy.map(Into::into),
            presence: None,
            created_at: conversation.created_at.timestamp_millis(),
            updated_at: conversation.updated_at.timestamp_millis(),
            member_count,
            channel_id,
            attributes: conversation.attributes,
        }
    }
}

impl From<Conversation> for ProtoConversation {
    fn from(conversation: Conversation) -> Self {
        Self {
            conversation_id: conversation.conversation_id,
            conversation_type: conversation.conversation_type.as_int(),
            business_type: conversation.business_type,
            channel_id: conversation.channel_id,
            attributes: conversation.attributes,
            participants: conversation
                .participants
                .into_iter()
                .map(Into::into)
                .collect(),
            visibility: conversation.visibility.code(),
            lifecycle_state: conversation.lifecycle_state.code(),
            created_at: Some(timestamp_from_datetime(conversation.created_at)),
            updated_at: Some(timestamp_from_datetime(conversation.updated_at)),
            policy: conversation.policy.map(Into::into),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{ProtoConversationDetail, ProtoConversationSummary};
    use crate::domain::{
        Conversation, ConversationLifecycleState, ConversationParticipant, ConversationSummary,
        ConversationType, ConversationVisibility,
    };
    use chrono::Utc;
    use std::collections::HashMap;

    fn proto_summary(summary: ConversationSummary) -> ProtoConversationSummary {
        summary.into()
    }

    fn domain_to_conversation_detail(conversation: Conversation) -> ProtoConversationDetail {
        conversation.into()
    }

    #[test]
    fn proto_summary_emits_canonical_conversation_type_name() {
        let proto = proto_summary(ConversationSummary {
            conversation_id: "c1".to_string(),
            conversation_type: ConversationType::Single,
            ..test_summary()
        });

        assert_eq!(proto.conversation_type, "single");
    }

    fn test_participant(user_id: &str) -> ConversationParticipant {
        ConversationParticipant {
            user_id: user_id.to_string(),
            roles: Vec::new(),
            muted: false,
            pinned: false,
            attributes: HashMap::new(),
            visible_from_seq: 0,
            mention_only: false,
        }
    }

    /// 单聊必须下发 member_preview：`channel_id` / `display_name` 对单聊恒为空，
    /// 客户端只能靠它解析对端。曾经在这里把单聊清成空 Vec，桌面端单聊标题
    /// 恒显示「会话」、在线状态恒显示「离线」、头像也拿不到——三个现象同一个根因。
    #[test]
    fn proto_summary_keeps_member_preview_for_single_conversation() {
        let proto = proto_summary(ConversationSummary {
            conversation_id: "1ACMMFNV3ETSP55A4X".to_string(),
            conversation_type: ConversationType::Single,
            member_preview: vec![
                test_participant("351004571536982016"),
                test_participant("351004578893791232"),
            ],
            ..test_summary()
        });

        let peers: Vec<&str> = proto
            .member_preview
            .iter()
            .map(|p| p.user_id.as_str())
            .collect();
        assert_eq!(
            peers,
            vec!["351004571536982016", "351004578893791232"],
            "单聊 member_preview 被清空，客户端将无法解析对端"
        );
    }

    /// 单聊没有会话名时 `display_name` 下发空串，不拿 `channel_id`（对端账号）顶替名字；
    /// 只有空白的名字同样不是名字。
    #[test]
    fn proto_summary_single_without_name_emits_empty_display_name() {
        for stored in [None, Some(String::new()), Some("  ".to_string())] {
            let proto = proto_summary(ConversationSummary {
                conversation_id: "1ACMMFNV3ETSP55A4X".to_string(),
                conversation_type: ConversationType::Single,
                channel_id: "351004578893791232".to_string(),
                display_name: stored.clone(),
                ..test_summary()
            });
            assert_eq!(proto.display_name, "", "stored display_name {stored:?}");
            assert_eq!(proto.channel_id, "351004578893791232");
        }

        let named = proto_summary(ConversationSummary {
            conversation_type: ConversationType::Single,
            channel_id: "351004578893791232".to_string(),
            display_name: Some("Alice".to_string()),
            ..test_summary()
        });
        assert_eq!(named.display_name, "Alice");
    }

    /// 本人的「仅 @我」与「全部消息通知」都带进摘要，两项各自独立。
    #[test]
    fn proto_summary_carries_the_users_notification_settings() {
        let proto = proto_summary(ConversationSummary {
            conversation_id: "c1".to_string(),
            is_mention_only: false,
            notify_all: true,
            ..test_summary()
        });
        assert_eq!(proto.is_mention_only, Some(false));
        assert_eq!(proto.notify_all, Some(true));

        let proto = proto_summary(ConversationSummary {
            conversation_id: "c1".to_string(),
            is_mention_only: true,
            notify_all: false,
            ..test_summary()
        });
        assert_eq!(proto.is_mention_only, Some(true));
        assert_eq!(proto.notify_all, Some(false));
    }

    #[test]
    fn proto_summary_emits_last_message_preview_text() {
        let proto = proto_summary(ConversationSummary {
            conversation_id: "c1".to_string(),
            last_message_id: Some("m1".to_string()),
            last_message_preview: Some("hello preview".to_string()),
            ..test_summary()
        });

        let last_message = proto.last_message.expect("last message preview");
        assert_eq!(last_message.message_id, "m1");
        assert_eq!(last_message.text, "hello preview");
    }

    #[test]
    fn proto_summary_sync_watermark_includes_settings_changes_after_last_message() {
        let proto = proto_summary(ConversationSummary {
            last_message_time: Some(chrono::DateTime::from_timestamp_millis(1_000).unwrap()),
            server_cursor_ts: Some(2_000),
            is_pinned: true,
            settings_version: 1,
            ..test_summary()
        });
        assert_eq!(proto.updated_at, 2_000);
        assert_eq!(proto.last_message.unwrap().created_at, 1_000);
        assert!(proto.is_pinned);
        assert_eq!(proto.user_settings_version, 1);
    }

    #[test]
    fn proto_summary_sync_watermark_keeps_newer_message_and_missing_values() {
        for (message_ms, settings_ms, expected) in [
            (Some(3_000), Some(2_000), 3_000),
            (None, Some(2_000), 2_000),
            (Some(3_000), None, 3_000),
            (None, None, 0),
        ] {
            let proto = proto_summary(ConversationSummary {
                last_message_time: message_ms
                    .map(|ms| chrono::DateTime::from_timestamp_millis(ms).unwrap()),
                server_cursor_ts: settings_ms,
                ..test_summary()
            });
            assert_eq!(proto.updated_at, expected);
        }
    }

    #[test]
    fn conversation_detail_emits_canonical_conversation_type_name() {
        let now = Utc::now();
        let proto = domain_to_conversation_detail(Conversation {
            app_id: "0".to_string(),
            conversation_id: "c1".to_string(),
            conversation_type: ConversationType::Channel,
            business_type: String::new(),
            channel_id: "channel-1".to_string(),
            display_name: None,
            attributes: HashMap::new(),
            participants: Vec::new(),
            visibility: ConversationVisibility::Private,
            lifecycle_state: ConversationLifecycleState::Active,
            policy: None,
            created_at: now,
            updated_at: now,
        });

        assert_eq!(proto.conversation_type, "channel");
    }

    fn test_summary() -> ConversationSummary {
        ConversationSummary {
            conversation_id: String::new(),
            conversation_type: ConversationType::Unspecified,
            business_type: None,
            last_message_id: None,
            last_message_time: None,
            last_sender_id: None,
            last_message_type: None,
            last_content_type: None,
            last_message_preview: None,
            unread_count: 0,
            last_read_seq: 0,
            metadata: HashMap::new(),
            server_cursor_ts: None,
            display_name: None,
            last_message_seq: None,
            channel_id: String::new(),
            participant_version: 0,
            member_preview: Vec::new(),
            is_muted: false,
            is_mention_only: false,
            notify_all: false,
            is_pinned: false,
            is_archived: false,
            settings_version: 0,
            draft: None,
            visible_after_seq: 0,
        }
    }

    #[test]
    fn recent_unread_rows_map_to_the_wire_shape() {
        use super::{ProtoRecentUnreadConversation, RecentUnreadConversation};
        use chrono::TimeZone;
        let wire = ProtoRecentUnreadConversation::from(RecentUnreadConversation {
            conversation_id: "conv-1".into(),
            last_message_seq: 42,
            last_message_id: "m-42".into(),
            last_sender_id: "bob".into(),
            last_message_time: Utc
                .timestamp_millis_opt(1_760_000_000_123)
                .single()
                .unwrap(),
            unread_count: 3,
        });
        assert_eq!(wire.conversation_id, "conv-1");
        assert_eq!(wire.last_message_seq, 42);
        assert_eq!(wire.last_message_id, "m-42");
        assert_eq!(wire.last_message_time, 1_760_000_000_123);
        assert_eq!(wire.last_sender_id, "bob");
        assert_eq!(wire.unread_count, 3);
    }
}
