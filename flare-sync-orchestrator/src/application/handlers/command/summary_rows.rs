//! 快照行到会话摘要：最新消息、会话类型、预览文案。

use super::*;
use flare_im_core_protocol_grpc_types::common::ConversationType as ProtoConversationType;

pub(super) fn latest_message(item: &SnapshotConversationRow) -> Option<&Message> {
    item.messages
        .iter()
        .filter(|message| {
            message
                .attributes
                .get("__sync_skip")
                .is_none_or(|reason| reason.trim().is_empty())
        })
        .max_by_key(|message| message.conversation_seq)
}

pub(super) fn conversation_type_int(message: Option<&Message>) -> i32 {
    let Some(msg) = message else {
        return 0;
    };
    msg.conversation_type
}

pub(super) fn conversation_type_from_summary(value: &str) -> i32 {
    match value.trim() {
        "single" => ProtoConversationType::Single as i32,
        "group" => ProtoConversationType::Group as i32,
        "ai" => ProtoConversationType::Ai as i32,
        "system" => ProtoConversationType::System as i32,
        "customer" => ProtoConversationType::Customer as i32,
        "temp" => ProtoConversationType::Temp as i32,
        "channel" => ProtoConversationType::Channel as i32,
        "broadcast" => ProtoConversationType::Broadcast as i32,
        "unspecified" | "" => ProtoConversationType::Unspecified as i32,
        _ => ProtoConversationType::Unspecified as i32,
    }
}

pub(super) fn conversation_type_label(value: i32) -> &'static str {
    match ProtoConversationType::try_from(value).ok() {
        Some(ProtoConversationType::Single) => "single",
        Some(ProtoConversationType::Group) => "group",
        Some(ProtoConversationType::Ai) => "ai",
        Some(ProtoConversationType::System) => "system",
        Some(ProtoConversationType::Customer) => "customer",
        Some(ProtoConversationType::Temp) => "temp",
        Some(ProtoConversationType::Channel) => "channel",
        Some(ProtoConversationType::Broadcast) => "broadcast",
        _ => "unspecified",
    }
}

/// 同步补丁摘要 `channel_id`。
///
/// 单聊的对端路由以 Conversation Bootstrap 从成员表解析出的 channel_id 为准；
/// 最新消息体里的 channel_id 可能来自历史坏数据或旧客户端，不能覆盖它。
pub(super) fn merge_sync_summary_channel_id(
    from_message: &str,
    hint: &ConversationSyncRoutingHint,
) -> String {
    // 与 conversation_type 同理：channel_id 也以**会话自身**为准，
    // 消息上那份只在会话没给出时兜底。
    //
    // 曾经只对单聊做了这个保护，群聊/频道走的是「消息优先」——于是一条
    // channel_id 缺省的群消息就把群会话的 channel_id 污染成了某个 user_id
    // （实测群会话 channel_id 从群 ID 351949143293296640 变成了我自己的
    // user_id），而 channel_id 对群聊就是群 ID：端上据此查群名，
    // 查不到就退化成「会话」——冷启正确、收到一条消息后退化，极难定位。
    if !hint.channel_id.is_empty() {
        return hint.channel_id.clone();
    }
    from_message.to_string()
}

/// 会话类型以**会话自身**为准，消息里的只在会话没给出类型时兜底。
///
/// 反过来（让消息覆盖会话）是失败开放：`conversation_type` 是 Message 上的字段，
/// 任何一条填错或没填的消息都会把整个会话的类型翻转——而客户端拿它做的是
/// 不可逆的判断。实测一条 conversation_type 缺省的群消息，就让群会话在同步下发时
/// 被标成单聊，客户端据此把会话 ID 从 2A… 改写成 1A…（canonicalize_single_chat_conversation），
/// 群名、成员、标题全部失效，而服务端 conversations 表里类型一直是正确的。
///
/// hint 来自 conversation 服务的 bootstrap，是权威值；消息里的那份是冗余副本。
/// 冗余副本不该压过权威来源。
pub(super) fn merge_sync_summary_conversation_type(from_message: i32, hint: i32) -> i32 {
    if hint > 0 {
        return hint;
    }
    from_message
}

/// 从消息 content 派生会话列表预览文本:文本类取正文,媒体/卡片等取占位标签。
/// 供 `message_preview` 在 `attributes["text_preview"]` 缺失时兜底(历史消息普遍未写该属性)。
pub(super) fn preview_text_from_content(
    content: Option<&flare_im_core_protocol_grpc_types::common::MessageContent>,
) -> String {
    use flare_im_core_protocol_grpc_types::common::message_content::Content;
    let Some(mc) = content else {
        return String::new();
    };
    match &mc.content {
        Some(Content::Text(t)) => t.text.clone(),
        Some(Content::RichText(_)) => "[富文本]".to_string(),
        Some(Content::Image(_)) | Some(Content::ImageGroup(_)) => "[图片]".to_string(),
        Some(Content::Video(_)) => "[视频]".to_string(),
        Some(Content::Audio(_)) => "[语音]".to_string(),
        Some(Content::File(_)) => "[文件]".to_string(),
        Some(Content::Location(_)) => "[位置]".to_string(),
        Some(Content::Sticker(_)) | Some(Content::Emoji(_)) => "[表情]".to_string(),
        Some(Content::Card(_)) | Some(Content::AppCard(_)) | Some(Content::LinkCard(_)) => {
            "[卡片]".to_string()
        }
        Some(Content::Quote(_)) => "[引用]".to_string(),
        Some(Content::Forward(_)) => "[转发]".to_string(),
        Some(Content::Notification(_)) | Some(Content::System(_)) => "[系统消息]".to_string(),
        Some(_) => "[消息]".to_string(),
        None => String::new(),
    }
}

pub(super) fn message_preview(message: Option<&Message>, sent_at: i64) -> Option<MessagePreview> {
    message.map(|m| {
        // 优先 attributes["text_preview"](写入方已算好);缺失/空时从 content 派生。
        let text = m
            .attributes
            .get("text_preview")
            .filter(|t| !t.trim().is_empty())
            .cloned()
            .unwrap_or_else(|| preview_text_from_content(m.content.as_ref()));
        MessagePreview {
            message_id: m.server_id.clone(),
            sender_id: m.sender_id.clone(),
            message_type: m.message_type,
            text,
            created_at: sent_at,
        }
    })
}

pub(super) fn normalize_participant_read_seq(
    _max_seq: u64,
    _unread_count: u32,
    last_read_seq: u64,
) -> u64 {
    last_read_seq
}

pub(super) fn snapshot_row_to_summary(
    item: &SnapshotConversationRow,
    hint: &ConversationSyncRoutingHint,
) -> ConversationSummaryView {
    let latest = latest_message(item);
    let mut ext = HashMap::new();
    if let Some(msg) = latest {
        ext.extend(msg.attributes.clone());
    }
    let max_seq = item.last_conversation_seq;
    let peer_read_seq = if hint.peer_read_seq <= max_seq {
        hint.peer_read_seq
    } else {
        tracing::warn!(
            conversation_id = %item.conversation_id,
            peer_read_seq = hint.peer_read_seq,
            max_seq,
            "drop impossible peer_read_seq from conversation summary"
        );
        0
    };
    ext.insert("peer_read_seq".to_string(), peer_read_seq.to_string());
    let display_name = ext.get("display_name").cloned().unwrap_or_default();
    let avatar_url = ext.get("avatar_url").cloned().unwrap_or_default();
    let type_from_msg = conversation_type_int(latest);
    let conversation_type =
        merge_sync_summary_conversation_type(type_from_msg, hint.conversation_type);
    let channel_from_msg = latest.map(|m| m.channel_id.as_str()).unwrap_or_default();
    let channel_id = merge_sync_summary_channel_id(channel_from_msg, hint);
    let visible_after_seq = hint.visible_after_conversation_seq;
    let last_read_seq = normalize_participant_read_seq(
        max_seq,
        item.unread_count.max(0) as u32,
        item.last_read_seq,
    )
    .max(visible_after_seq);
    let last_message = if visible_after_seq > 0 && max_seq <= visible_after_seq {
        None
    } else {
        message_preview(latest, item.last_message_at)
    };
    let unread_count = if visible_after_seq > 0 && max_seq <= visible_after_seq {
        0
    } else {
        item.unread_count as u32
    };
    ConversationSummaryView {
        conversation_id: item.conversation_id.clone(),
        conversation_type: conversation_type_label(conversation_type).to_string(),
        display_name,
        avatar_url,
        last_message,
        unread_count,
        max_conversation_seq: max_seq,
        last_read_seq,
        is_muted: hint.is_muted,
        is_mention_only: hint.is_mention_only,
        notify_all: hint.notify_all,
        is_pinned: hint.is_pinned,
        is_archived: hint.is_archived,
        user_settings_version: hint.user_settings_version,
        draft: hint.draft.clone(),
        visible_after_conversation_seq: visible_after_seq,
        updated_at: item.last_message_at,
        // ext 来自最新消息的 attributes（见上 `ext.extend(msg.attributes)`），消息从不携带
        // member_count，故 `ext["member_count"]` 恒缺失 → 旧代码 unwrap_or(0) 恒 0。
        // 客户端(flare-im-core-sdk conversation.rs)对 member_count=0 会兜底 `.max(member_preview.len())`，
        // 而大群 member_preview 已按 MEMBER_PREVIEW_LIMIT 截断 → 冷启的十万群头部显示成"10 位成员"。
        // participant_version 在冷启摘要里被仓储层置为真实成员数（postgres_repository：
        // `summary.participant_version = COUNT(*)`），用它作权威兜底。
        member_count: ext
            .get("member_count")
            .and_then(|v| v.parse::<i32>().ok())
            .filter(|&c| c > 0)
            .unwrap_or_else(|| i32::try_from(hint.participant_version).unwrap_or(0)),
        channel_id,
        participant_version: hint.participant_version,
        // 单聊同样下发 member_preview（恒 2 人）：单聊行的 channel_id / display_name
        // 装不下各自的对端，客户端只能靠它解析「对端是谁」。清空会让端上标题
        // 退化成「会话」、在线状态恒「离线」、头像取不到。
        //
        // ⚠️ 这是第三处——仓储层与 conversation 的 gRPC 转换层各有一处同样的排除。
        // 冷启走的是本文件的 bundle 同步路径，只修那两处的话客户端照旧拿不到。
        member_preview: hint.member_preview.clone(),
        attributes: ext,
    }
}
