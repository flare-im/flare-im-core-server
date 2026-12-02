//! 会话聚合的纯规则：建会话时的 ID 与路由、成员补齐、摘要补全、清除历史的边界。无 IO、无 async。

use std::collections::HashMap;

use chrono::TimeZone;
use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, Result};
use flare_im_transport::conversation::{
    generate_ai_conversation_id, generate_broadcast_conversation_id,
    generate_channel_conversation_id, generate_customer_conversation_id,
    generate_group_conversation_id, generate_single_chat_conversation_id,
    generate_system_conversation_id, generate_temp_conversation_id,
};
use flare_proto::common::Message;
use flare_proto::common::message_content::Content;
use uuid::Uuid;

use crate::domain::{
    ConversationParticipant, ConversationSummary, ConversationType, HistoryEpochFence,
    HistoryPurgeBoundary,
};

pub mod notification_settings;
pub mod read_receipt;

/// 纪元属性名（消息 attributes 的键）的长度上限，字节。
const MAX_EPOCH_ATTRIBUTE_LEN: usize = 128;

/// An explicit single-chat open restores the caller's own hidden row. Reuse
/// the stored identity and attributes; never reopen the other participant.
pub(crate) fn participants_for_ensure(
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

/// 清除会话历史的边界，可带纪元围栏。
///
/// `before_epoch == 0`：只按时间边界，`before_ms` 必须为正，`epoch_attribute` 必须为空。
/// `before_epoch > 0`：消息 attributes 里 `epoch_attribute` 是非负整数的，纪元小于
/// `before_epoch` 才删，与时间无关；其余消息回落到 `before_ms`，此时 `before_ms` 可以为 0
/// （这类消息一条不删）。负的纪元或时间一律是参数错误。
pub(crate) fn history_purge_boundary(
    before_ms: i64,
    epoch_attribute: &str,
    before_epoch: i64,
) -> Result<HistoryPurgeBoundary> {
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
        Some(HistoryEpochFence {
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
    Ok(HistoryPurgeBoundary {
        before,
        epoch_fence,
    })
}

/// 频道/广播会话的路由 ID 与落库的 channel_id（单聊恒为空）。
pub(crate) fn resolve_channel_route(
    conversation_type: ConversationType,
    attributes: &HashMap<String, String>,
    stored_channel_id: &str,
) -> Result<(Option<String>, String)> {
    let resolved_channel_route_id = match conversation_type {
        ConversationType::Channel => Some(required_route_id(
            &attributes,
            "channel_id",
            Some(stored_channel_id),
            "channel",
        )?),
        ConversationType::Broadcast => Some(required_route_id(
            &attributes,
            "broadcast_id",
            Some(stored_channel_id),
            "broadcast",
        )?),
        _ => None,
    };
    let normalized_channel_id = match conversation_type {
        ConversationType::Single => String::new(),
        ConversationType::Channel | ConversationType::Broadcast => {
            resolved_channel_route_id.clone().unwrap_or_default()
        }
        _ => stored_channel_id.to_string(),
    };
    Ok((resolved_channel_route_id, normalized_channel_id))
}

/// 未指定 conversation_id 时按会话类型生成。`caller_user_id` 是调用上下文里的用户，AI 会话没有
/// 参与者时用它。
pub(crate) fn generate_conversation_id(
    caller_user_id: Option<&str>,
    tenant_id: &str,
    conversation_type: ConversationType,
    participants: &[ConversationParticipant],
    attributes: &HashMap<String, String>,
    resolved_channel_route_id: Option<&str>,
) -> Result<String> {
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
                .unwrap_or_else(|| caller_user_id.unwrap_or("unknown"));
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
            let Some(channel_id) = resolved_channel_route_id else {
                return Err(ErrorBuilder::new(
                    ErrorCode::InvalidParameter,
                    "channel conversation requires channel_id",
                )
                .build_error());
            };
            generate_channel_conversation_id(channel_id)
        }
        ConversationType::Broadcast => {
            let Some(broadcast_id) = resolved_channel_route_id else {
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
    Ok(conversation_id)
}

/// 用存储里取到的最后一条消息补全会话摘要。
pub(crate) fn apply_last_message(summary: &mut ConversationSummary, last_msg: &Message) {
    summary.last_message_id = Some(last_msg.server_id.clone());

    let last_message_at = last_msg.created_at;
    summary.last_message_time = if last_message_at > 0 {
        chrono::Utc.timestamp_millis_opt(last_message_at).single()
    } else {
        None
    };

    summary.last_sender_id = Some(last_msg.sender_id.clone());
    summary.last_message_type = Some(last_msg.message_type() as i32);

    summary.last_content_type = last_msg
        .content
        .as_ref()
        .and_then(|mc| mc.content.as_ref().map(content_type_label));
    summary.last_message_preview = last_message_preview_text(last_msg);

    // 更新 server_cursor_ts 为最后消息的毫秒时间戳
    if last_message_at > 0 {
        summary.server_cursor_ts = Some(last_message_at);
    }
}

fn content_type_label(content: &Content) -> String {
    match content {
        Content::Text(_) => "text",
        Content::Image(_) => "image",
        Content::Video(_) => "video",
        Content::Audio(_) => "audio",
        Content::File(_) => "file",
        Content::Location(_) => "location",
        Content::Card(_) => "card",
        Content::Sticker(_) => "sticker",
        Content::Emoji(_) => "emoji",
        Content::Quote(_) => "quote",
        Content::LinkCard(_) => "link_card",
        Content::Forward(_) => "forward",
        Content::Thread(_) => "thread",
        Content::AppCard(_) => "app_card",
        Content::RichText(_) => "rich_text",
        Content::ImageGroup(_) => "image_group",
        Content::System(_) => "system",
        Content::Notification(_) => "notification",
        Content::Custom(_) => "custom",
        Content::Placeholder(_) => "placeholder",
    }
    .to_string()
}

pub(crate) fn valid_conversation_summary_id(conversation_id: &str) -> bool {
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

pub(crate) fn parse_cursor(cursor: Option<&str>) -> (Option<i64>, String) {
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
    use crate::domain::ConversationParticipant;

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
