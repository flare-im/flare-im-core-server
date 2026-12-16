use std::sync::Arc;

use flare_im_core_contracts::abstractions::storage_payload::{EXTRA_KEY_SYNC, EXTRA_KEY_TAGS};
use flare_im_core_contracts::app::normalize_app_id;
use flare_im_core_contracts::app::normalize_optional_app_id;
use flare_im_core_hooks::hooks::MessageDraft;
use flare_im_core_hooks::hooks::hook_context_fields::{HookContextFields, set_hook_context_data};
use flare_im_core_protocol::common::{Message, MessageContent, RetentionMode, RetentionTrigger};
use flare_im_server_runtime::context::{Context, Ctx};
use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, Result};
use flare_im_server_runtime::grpc::middleware::signed_context::VerifiedContext;
use flare_im_server_runtime::mq::nats::consumer::context_from_nats_headers;
use prost::Message as _;
use serde_json::json;

fn non_empty(value: String) -> Option<String> {
    if value.trim().is_empty() {
        None
    } else {
        Some(value)
    }
}

fn extract_client_message_id(message: &Message) -> Option<String> {
    message
        .attributes
        .get("client_message_id")
        .cloned()
        .filter(|id| !id.is_empty())
}

fn message_content_bytes(content: Option<&MessageContent>) -> Vec<u8> {
    content
        .map(|content| content.encode_to_vec())
        .unwrap_or_default()
}

/// `Message.conversation_type` 整型 → Hook/SDK 约定小写标签（与 `flare.common.v1.ConversationType` 一致）
fn conversation_type_int_to_label(ty: i32) -> String {
    match flare_im_core_protocol::common::ConversationType::try_from(ty) {
        Ok(flare_im_core_protocol::common::ConversationType::Unspecified) => {
            "unspecified".to_string()
        }
        Ok(flare_im_core_protocol::common::ConversationType::Single) => "single".to_string(),
        Ok(flare_im_core_protocol::common::ConversationType::Group) => "group".to_string(),
        Ok(flare_im_core_protocol::common::ConversationType::Ai) => "ai".to_string(),
        Ok(flare_im_core_protocol::common::ConversationType::Customer) => "customer".to_string(),
        Ok(flare_im_core_protocol::common::ConversationType::System) => "system".to_string(),
        Ok(flare_im_core_protocol::common::ConversationType::Temp) => "temp".to_string(),
        Ok(flare_im_core_protocol::common::ConversationType::Channel) => "channel".to_string(),
        Ok(flare_im_core_protocol::common::ConversationType::Broadcast) => "broadcast".to_string(),
        Err(_) => "unknown".to_string(),
    }
}

/// 从 Ctx + Message 构建 hook_context（Message 的 envelope 在 extra）
pub fn build_hook_context_from_ctx(ctx: &Ctx, request: &Message) -> Ctx {
    use flare_im_core_hooks::hooks::hook_context_fields::{
        get_hook_context_data, set_hook_context_data,
    };
    let mut hook_ctx = (**ctx).clone();
    if ctx.get_data::<VerifiedContext>().is_none()
        && hook_ctx.request_id().is_empty()
        && let Some(request_id) = request
            .attributes
            .get("x-request-id")
            .filter(|id| !id.is_empty())
    {
        let mut new_ctx = Context::with_request_id(request_id.clone());
        if let Some(app_id) = ctx.app_id() {
            new_ctx = new_ctx.with_app_id(normalize_app_id(app_id));
        }
        if let Some(user_id) = ctx.user_id() {
            new_ctx = new_ctx.with_user_id(user_id);
        }
        hook_ctx = new_ctx;
    }
    let mut hook_data = get_hook_context_data(&hook_ctx)
        .cloned()
        .unwrap_or_default();
    hook_data.conversation_id = non_empty(request.conversation_id.clone());
    hook_data.tags = request
        .attributes
        .get(EXTRA_KEY_TAGS)
        .and_then(|s| serde_json::from_str(s).ok())
        .unwrap_or_default();
    if let Some(trace_id) = request
        .attributes
        .get("x-trace-id")
        .filter(|s| !s.is_empty())
    {
        hook_ctx = hook_ctx.with_trace_id(trace_id.clone());
    }
    if ctx.get_data::<VerifiedContext>().is_none()
        && let Some(user_id) = request
            .attributes
            .get("x-user-id")
            .filter(|s| !s.is_empty())
    {
        hook_ctx = hook_ctx.with_user_id(user_id.clone());
    }
    hook_data.sender_id = non_empty(request.sender_id.clone());
    let conversation_type_str = conversation_type_int_to_label(request.conversation_type);
    hook_data.conversation_type = Some(conversation_type_str.clone());
    if request.conversation_type == flare_im_core_protocol::common::ConversationType::Single as i32
        && !request.channel_id.is_empty()
    {
        hook_data
            .attributes
            .entry("receiver_id".into())
            .or_insert(request.channel_id.clone());
    }
    if request.conversation_type == flare_im_core_protocol::common::ConversationType::Group as i32
        && !request.channel_id.is_empty()
    {
        hook_data
            .attributes
            .entry("group_id".into())
            .or_insert(request.channel_id.clone());
    }
    let message_type_str = match request.message_type {
        1 => "text",
        2 => "image",
        3 => "video",
        4 => "audio",
        5 => "file",
        _ => "unknown",
    };
    hook_data.message_type = Some(message_type_str.to_string());
    Arc::new(set_hook_context_data(hook_ctx, hook_data))
}

/// 从 Message.attributes 还原 Ctx（MQ 编解码）
///
/// attributes 没带应用时只补显式配置的默认应用；没有就不设应用，由 [`merge_context`] 取发送
/// 上下文的应用。以前这里盖上 "0"，合并时又只在缺应用时才取原上下文，未验证上下文的
/// Hook 上下文因此一律成了应用 0（W11-T）。
pub fn build_hook_context(request: &Message, default_app: Option<&String>) -> Ctx {
    let mut ctx = context_from_nats_headers(&request.attributes);
    if normalize_optional_app_id(ctx.app_id()).is_none()
        && let Some(app_id) = normalize_optional_app_id(default_app.map(String::as_str))
    {
        ctx = Arc::new((*ctx).clone().with_app_id(app_id));
    }
    let mut hook_data = HookContextFields::new();
    hook_data.conversation_id = non_empty(request.conversation_id.clone());
    hook_data.tags = request
        .attributes
        .get(EXTRA_KEY_TAGS)
        .and_then(|s| serde_json::from_str(s).ok())
        .unwrap_or_default();
    for (k, v) in &request.attributes {
        if k.as_str() != EXTRA_KEY_TAGS && !k.starts_with("x-") {
            hook_data.tags.insert(k.clone(), v.clone());
        }
    }
    if let Some(app_id_val) = request.attributes.get("x-app-id") {
        hook_data
            .attributes
            .entry("app_id".into())
            .or_insert(normalize_app_id(app_id_val));
    }

    if request.content.is_some() {
        hook_data.sender_id = non_empty(request.sender_id.clone());
        let conversation_type_str = conversation_type_int_to_label(request.conversation_type);
        hook_data.conversation_type = non_empty(conversation_type_str.clone());
        let message_type_label = detect_message_type(request);
        hook_data.message_type = Some(message_type_label.to_string());
        if let Some(conv_id) = &hook_data.conversation_id {
            let mut c = (*ctx).clone();
            c = c.with_session_id(conv_id.clone());
            ctx = Arc::new(c);
        }
        hook_data
            .attributes
            .entry("business_type".into())
            .or_insert(
                request
                    .attributes
                    .get("business_type")
                    .cloned()
                    .unwrap_or_default(),
            );
        hook_data
            .attributes
            .entry("conversation_type".into())
            .or_insert(conversation_type_str.clone());
        if request.conversation_type
            == flare_im_core_protocol::common::ConversationType::Single as i32
            && !request.channel_id.is_empty()
        {
            hook_data
                .attributes
                .entry("receiver_id".into())
                .or_insert(request.channel_id.clone());
        }
        if !request.conversation_id.is_empty() {
            hook_data
                .attributes
                .entry("conversation_id".into())
                .or_insert(request.conversation_id.clone());
        }
        if let Some(client_msg_id) = extract_client_message_id(request) {
            hook_data
                .attributes
                .entry("client_message_id".into())
                .or_insert(client_msg_id);
        }
        hook_data
            .attributes
            .entry("message_type_label".into())
            .or_insert(message_type_label.to_string());
        let sync = request.attributes.get(EXTRA_KEY_SYNC).map(|s| s.as_str()) == Some("true");
        hook_data
            .attributes
            .entry("sync".into())
            .or_insert(sync.to_string());
    }

    let hook_data = hook_data.occurred_now();

    // 将 HookContextFields 存储到 Context
    let mut c = (*ctx).clone();
    c = set_hook_context_data(c, hook_data);
    Arc::new(c)
}

pub fn build_draft_from_request(request: &Message) -> Result<MessageDraft> {
    let content_bytes = message_content_bytes(request.content.as_ref());
    let mut draft = MessageDraft::new(content_bytes);
    draft.transient_content = request.retention_policy.as_ref().is_some_and(|policy| {
        policy.mode() == RetentionMode::AfterRead && policy.trigger() == RetentionTrigger::AfterRead
    });
    let message_type_label = detect_message_type(request);
    if let Some(id) = non_empty(request.server_id.clone()) {
        draft.set_message_id(id);
    }
    if let Some(conv) = non_empty(request.conversation_id.clone()) {
        draft.set_conversation_id(conv);
    }
    draft.offline_push_info = request.offline_push_info.clone();
    draft.headers = request
        .attributes
        .get(EXTRA_KEY_TAGS)
        .and_then(|s| serde_json::from_str(s).ok())
        .unwrap_or_default();
    draft.metadata = draft_metadata(request, message_type_label);
    draft.extra("conversation_id", json!(request.conversation_id));
    let sync = request.attributes.get(EXTRA_KEY_SYNC).map(|s| s.as_str()) == Some("true");
    draft.extra("sync", json!(sync));
    draft.extra("request_context", request_context(request));
    if let Some(app_id) = request.attributes.get("x-app-id") {
        draft.extra(
            "app_context",
            json!({
                "app_id": app_id,
                "business_type": request.attributes.get("business_type").unwrap_or(&"".to_string()),
                "environment": request.attributes.get("environment").unwrap_or(&"".to_string()),
                "attributes": { "labels": {}, "custom_attributes": request.attributes.clone() },
            }),
        );
    }
    Ok(draft)
}

/// 草稿的 metadata：请求属性去掉内部键，补齐会话、消息与内容类型等路由字段。
fn draft_metadata(
    request: &Message,
    message_type_label: &str,
) -> std::collections::HashMap<String, String> {
    let mut metadata = request.attributes.clone();
    metadata.remove(EXTRA_KEY_SYNC);
    metadata.remove(EXTRA_KEY_TAGS);
    metadata.entry("business_type".into()).or_insert(
        request
            .attributes
            .get("business_type")
            .cloned()
            .unwrap_or_default(),
    );
    let conversation_type_str = conversation_type_int_to_label(request.conversation_type);
    metadata
        .entry("conversation_type".into())
        .or_insert(conversation_type_str);
    metadata
        .entry("message_type".into())
        .or_insert(message_type_label.to_string());
    // content_type 从 typed MessageContent 推断。
    let decoded_content = request.content.as_ref();
    let content_type_label = decoded_content
        .as_ref()
        .map(|c| match &c.content {
            Some(flare_im_core_protocol::common::message_content::Content::Text(_)) => "text",
            Some(flare_im_core_protocol::common::message_content::Content::Image(_)) => "image",
            Some(flare_im_core_protocol::common::message_content::Content::Video(_)) => "video",
            Some(flare_im_core_protocol::common::message_content::Content::Audio(_)) => "audio",
            Some(flare_im_core_protocol::common::message_content::Content::File(_)) => "file",
            Some(flare_im_core_protocol::common::message_content::Content::Location(_)) => {
                "location"
            }
            Some(flare_im_core_protocol::common::message_content::Content::Card(_)) => "card",
            Some(flare_im_core_protocol::common::message_content::Content::Notification(_)) => {
                "notification"
            }
            Some(flare_im_core_protocol::common::message_content::Content::System(_)) => "system",
            Some(flare_im_core_protocol::common::message_content::Content::Custom(_)) => "custom",
            Some(flare_im_core_protocol::common::message_content::Content::Forward(_)) => "forward",
            Some(flare_im_core_protocol::common::message_content::Content::LinkCard(_)) => {
                "link_card"
            }
            Some(flare_im_core_protocol::common::message_content::Content::Thread(_)) => "thread",
            Some(_) => "unspecified",
            None => "unspecified",
        })
        .unwrap_or("unspecified");
    metadata
        .entry("content_type".into())
        .or_insert(content_type_label.to_string());
    metadata
        .entry("sender_id".into())
        .or_insert(request.sender_id.clone());
    let receiver_list = if request.conversation_type
        == flare_im_core_protocol::common::ConversationType::Single as i32
        && !request.channel_id.is_empty()
    {
        vec![request.channel_id.clone()]
    } else {
        Vec::new()
    };
    metadata
        .entry("receiver_id".into())
        .or_insert(receiver_list.first().cloned().unwrap_or_default());
    if !request.channel_id.is_empty() {
        metadata
            .entry("channel_id".into())
            .or_insert(request.channel_id.clone());
    }
    if !request.conversation_id.is_empty() {
        metadata
            .entry("conversation_id".into())
            .or_insert(request.conversation_id.clone());
    }
    metadata
}

/// 草稿 extra 里的 request_context：请求 ID、追踪 ID 与非内部属性。
fn request_context(request: &Message) -> serde_json::Value {
    let request_id_value = request
        .attributes
        .get("x-request-id")
        .cloned()
        .unwrap_or_default();
    let mut request_context_json = json!({ "request_id": request_id_value });
    if let Some(trace_id) = request
        .attributes
        .get("x-trace-id")
        .filter(|s| !s.is_empty())
    {
        request_context_json["trace_id"] = json!(trace_id);
    }
    let mut attrs = serde_json::Map::new();
    for (k, v) in &request.attributes {
        if k.as_str() != EXTRA_KEY_SYNC && k.as_str() != EXTRA_KEY_TAGS && !k.starts_with("x-") {
            attrs.insert(k.clone(), json!(v));
        }
    }
    if !attrs.is_empty() {
        request_context_json["attributes"] = json!(attrs);
    }

    request_context_json
}

/// 把跑完 Hook 的草稿写回消息。
///
/// PreSend Hook 可能改写 `draft.payload`：必须与 `common.Message.content` 同步，否则 WAL 与推送仍带旧
/// 正文。调用链已经逐步校验过改写；这里解不开时报 Hook 失败（可重试的 503），消息不动，绝不把正文
/// 换成空的。
pub fn apply_draft_to_request(request: &mut Message, draft: &MessageDraft) -> Result<()> {
    // 没有正文的消息草稿也是空的，解出来的空内容不写回。
    if !draft.payload.is_empty() {
        let content = MessageContent::decode(draft.payload.as_slice()).map_err(|_| {
            ErrorBuilder::new(
                ErrorCode::ServiceUnavailable,
                "pre-send hook rewrite invalid",
            )
            .build_error()
        })?;
        request.content = Some(content);
    }
    if let Some(conv) = draft.conversation_id.as_ref() {
        request.conversation_id = conv.clone();
    }
    request.offline_push_info = draft.offline_push_info.clone();
    if let Ok(tags_json) = serde_json::to_string(&draft.headers) {
        request
            .attributes
            .insert(EXTRA_KEY_TAGS.to_string(), tags_json);
    }
    if let Some(message_id) = &draft.message_id {
        request.server_id = message_id.clone();
    }
    request.attributes = draft.metadata.clone();
    if let Some(label) = request.attributes.get("message_type") {
        use flare_im_core_protocol::common::MessageType;
        request.message_type = match label.as_str() {
            "text" => MessageType::Text as i32,
            "image" => MessageType::Image as i32,
            "video" => MessageType::Video as i32,
            "audio" => MessageType::Audio as i32,
            "file" => MessageType::File as i32,
            "location" => MessageType::Location as i32,
            "card" => MessageType::Card as i32,
            "notification" => MessageType::Notification as i32,
            "custom" => MessageType::Custom as i32,
            _ => MessageType::Unspecified as i32,
        };
    }
    for (key, value) in &draft.extra {
        if let Ok(serialized) = serde_json::to_string(value) {
            request.attributes.insert(key.clone(), serialized);
        }
    }
    Ok(())
}

pub fn merge_context(original: &Ctx, updated: Ctx) -> Ctx {
    use flare_im_core_hooks::hooks::hook_context_fields::{
        get_hook_context_data, set_hook_context_data,
    };

    let original_data = get_hook_context_data(original.as_ref())
        .cloned()
        .unwrap_or_default();
    let mut updated_data = get_hook_context_data(updated.as_ref())
        .cloned()
        .unwrap_or_default();

    // 合并 trace_id（如果 updated 没有）
    let mut merged_ctx = if original.get_data::<VerifiedContext>().is_some() {
        // Never replace a verified identity or lose its private marker with a
        // Context reconstructed from untrusted message attributes.
        (**original).clone()
    } else {
        (*updated).clone()
    };
    if merged_ctx.trace_id().is_empty() {
        if !updated.trace_id().is_empty() {
            merged_ctx = merged_ctx.with_trace_id(updated.trace_id());
        } else if !original.trace_id().is_empty() {
            merged_ctx = merged_ctx.with_trace_id(original.trace_id());
        }
    }

    // 应用以发送上下文为准：消息 attributes 还原出的应用只在发送上下文没有应用时才用。
    if let Some(app_id) = normalize_optional_app_id(original.app_id()) {
        merged_ctx = merged_ctx.with_app_id(app_id);
    }

    // 合并 HookContextFields
    if updated_data.sender_id.is_none() {
        updated_data.sender_id = original_data.sender_id.clone();
    }
    if updated_data.conversation_type.is_none() {
        updated_data.conversation_type = original_data.conversation_type.clone();
    }
    if updated_data.message_type.is_none() {
        updated_data.message_type = original_data.message_type.clone();
    }

    if updated_data.tags.is_empty() {
        updated_data.tags = original_data.tags.clone();
    }

    if updated_data.attributes.is_empty() {
        updated_data.attributes = original_data.attributes.clone();
    } else {
        for (key, value) in &original_data.attributes {
            updated_data
                .attributes
                .entry(key.clone())
                .or_insert(value.clone());
        }
    }

    if updated_data.request_metadata.is_empty() {
        updated_data.request_metadata = original_data.request_metadata.clone();
    }

    // 将合并后的 HookContextFields 存储到 Context
    Arc::new(set_hook_context_data(merged_ctx, updated_data))
}

fn detect_message_type(message: &Message) -> &'static str {
    use flare_im_core_protocol::common::MessageType;
    use std::convert::TryFrom;

    // 优先从 attributes 中获取 message_type 标签
    if let Some(label) = message.attributes.get("message_type") {
        return match label.as_str() {
            "text" | "text/plain" => "text",
            "binary" => "binary",
            "json" => "json",
            "image" => "image",
            "video" => "video",
            "audio" => "audio",
            "file" => "file",
            "sticker" => "sticker",
            "location" => "location",
            "card" => "card",
            "command" => "command",
            "event" => "event",
            "system" => "system",
            _ => "custom",
        };
    }

    // 从 MessageType 枚举推断（支持所有消息类型）
    match MessageType::try_from(message.message_type) {
        // 基础消息类型
        Ok(MessageType::Text) => "text",
        Ok(MessageType::Image) => "image",
        Ok(MessageType::Video) => "video",
        Ok(MessageType::Audio) => "audio",
        Ok(MessageType::File) => "file",
        Ok(MessageType::Location) => "location",
        Ok(MessageType::Card) => "card",
        Ok(MessageType::Custom) => "custom",
        Ok(MessageType::Notification) => "notification",
        Ok(MessageType::Forward) => "forward",
        Ok(MessageType::LinkCard) => "link_card",
        Ok(MessageType::Thread) => "thread",
        Ok(MessageType::AppCard) => "app_card",
        Ok(MessageType::RichText) => "rich_text",
        Ok(MessageType::ImageGroup) => "image_group",
        Ok(MessageType::Sticker) => "sticker",
        Ok(MessageType::Emoji) => "emoji",
        Ok(MessageType::Placeholder) => "placeholder",
        Ok(MessageType::System) => "system",
        Ok(_) | Err(_) => {
            if let Some(content) = message.content.as_ref() {
                match &content.content {
                    Some(flare_im_core_protocol::common::message_content::Content::Text(_)) => {
                        "text"
                    }
                    Some(flare_im_core_protocol::common::message_content::Content::Image(_)) => {
                        "image"
                    }
                    Some(flare_im_core_protocol::common::message_content::Content::Video(_)) => {
                        "video"
                    }
                    Some(flare_im_core_protocol::common::message_content::Content::Audio(_)) => {
                        "audio"
                    }
                    Some(flare_im_core_protocol::common::message_content::Content::File(_)) => {
                        "file"
                    }
                    Some(flare_im_core_protocol::common::message_content::Content::Location(_)) => {
                        "location"
                    }
                    Some(flare_im_core_protocol::common::message_content::Content::Card(_)) => {
                        "card"
                    }
                    Some(
                        flare_im_core_protocol::common::message_content::Content::Notification(_),
                    ) => "notification",
                    Some(flare_im_core_protocol::common::message_content::Content::System(_)) => {
                        "system"
                    }
                    Some(flare_im_core_protocol::common::message_content::Content::Custom(_)) => {
                        "custom"
                    }
                    Some(flare_im_core_protocol::common::message_content::Content::Forward(_)) => {
                        "forward"
                    }
                    Some(flare_im_core_protocol::common::message_content::Content::LinkCard(_)) => {
                        "link_card"
                    }
                    Some(flare_im_core_protocol::common::message_content::Content::Thread(_)) => {
                        "thread"
                    }
                    Some(_) => "unknown",
                    None => "unknown",
                }
            } else {
                "unknown"
            }
        }
    }
}

#[allow(dead_code)]
fn infer_from_content_type(raw: &str) -> &'static str {
    match raw.trim().to_lowercase().as_str() {
        "text/plain" | "text" | "plain_text" => "text",
        "markdown" | "text/markdown" | "rich_text" | "rich-text" => "rich_text",
        "image" | "image/png" | "image/jpeg" | "image/jpg" => "image",
        "video" | "video/mp4" | "video/mpeg" => "video",
        "audio" | "audio/aac" | "audio/mpeg" | "voice" => "audio",
        "file" | "application/octet-stream" | "application/pdf" | "application/zip" => "file",
        "sticker" | "emoji" => "sticker",
        "location" | "geo" | "geolocation" => "location",
        "card" | "share_card" | "invite_card" => "card",
        "command" | "cmd" => "command",
        "event" => "event",
        "system" | "system_message" => "system",
        _ => "custom",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flare_im_core_protocol::common::{TextContent, message_content::Content};

    #[test]
    fn retention_moderation_reads_body_but_uses_only_the_typed_policy() {
        let mut request = Message {
            content: Some(text("inspect this")),
            ..Default::default()
        };
        request
            .attributes
            .insert("transient_content".into(), "true".into());
        assert!(
            !build_draft_from_request(&request)
                .unwrap()
                .transient_content
        );
        request
            .attributes
            .insert("transient_content".into(), "false".into());
        request.retention_policy = Some(flare_im_core_contracts::message::burn_after_read_policy(
            Some(10),
            None,
        ));
        let draft = build_draft_from_request(&request).unwrap();
        assert!(draft.transient_content);
        assert_eq!(draft.payload, text("inspect this").encode_to_vec());
    }

    fn text(body: &str) -> MessageContent {
        MessageContent {
            content: Some(Content::Text(TextContent {
                text: body.to_string(),
                ..Default::default()
            })),
        }
    }

    /// 改写解不开时报可重试的错误，消息保持原样：以前 `.ok()` 把正文换成空的。
    #[test]
    fn an_undecodable_draft_is_an_error_and_leaves_the_message_alone() {
        let mut message = Message {
            content: Some(text("hello")),
            ..Default::default()
        };
        let mut draft = build_draft_from_request(&message).unwrap();
        draft.payload = vec![0xff, 0xff, 0xff];

        let error = apply_draft_to_request(&mut message, &draft).unwrap_err();

        assert_eq!(error.code(), Some(ErrorCode::ServiceUnavailable));
        assert!(error.is_retryable(), "{error}");
        assert_eq!(message.content, Some(text("hello")));
    }

    #[test]
    fn a_valid_rewrite_reaches_the_message() {
        let mut message = Message {
            content: Some(text("hello")),
            ..Default::default()
        };
        let mut draft = build_draft_from_request(&message).unwrap();
        draft.payload = text("***").encode_to_vec();

        apply_draft_to_request(&mut message, &draft).unwrap();

        assert_eq!(message.content, Some(text("***")));
    }

    /// 推送展示随草稿往返：Hook 填的标题写回消息，原有字段保留。
    #[test]
    fn a_push_title_set_by_a_hook_reaches_the_message() {
        use flare_im_core_protocol::common::OfflinePushInfo;

        let mut message = Message {
            content: Some(text("hello")),
            offline_push_info: Some(OfflinePushInfo {
                payload: "route".into(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let mut draft = build_draft_from_request(&message).unwrap();
        assert_eq!(draft.offline_push_info, message.offline_push_info);
        if let Some(info) = draft.offline_push_info.as_mut() {
            info.title = "t".into();
        }

        apply_draft_to_request(&mut message, &draft).unwrap();

        let info = message.offline_push_info.expect("push info");
        assert_eq!((info.title.as_str(), info.payload.as_str()), ("t", "route"));
    }

    /// 没有正文的消息不会被写回一个空内容。
    #[test]
    fn a_message_without_content_stays_without_content() {
        let mut message = Message::default();
        let draft = build_draft_from_request(&message).unwrap();

        apply_draft_to_request(&mut message, &draft).unwrap();

        assert_eq!(message.content, None);
    }
}
