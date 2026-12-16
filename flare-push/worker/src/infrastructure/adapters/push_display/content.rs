//! 消息内容本身能给出的正文，以及不论预览设置都只能用通用文案的内容。

use flare_im_core_protocol::common::ContentVisibility;
use flare_im_core_protocol::common::message_content::Content;
use flare_im_notify_rules::text::Phrase;

use super::{BodyCopy, CopyKind};
// E2EE 占位符判定与个推实现共用：内容加密时不能把密文当正文推出去。
use crate::infrastructure::adapters::push_getui::message_has_e2ee_placeholder;
use crate::infrastructure::adapters::push_text::clean_body;

/// 消息内容本身能给出的正文：带文字的类型取文字，其余按类型用占位。
pub(super) fn content_body(content: Option<&Content>) -> BodyCopy {
    let text_or = |raw: &str, placeholder| {
        clean_body(raw).map_or(BodyCopy::Placeholder(placeholder), BodyCopy::Text)
    };
    match content {
        None => BodyCopy::Generic(CopyKind::Message),
        Some(Content::Text(text)) => text_or(&text.text, Phrase::Message),
        Some(Content::RichText(rich)) => text_or(&rich.plain_text, Phrase::RichText),
        // 系统消息的展示文案由服务端渲染。
        Some(Content::System(system)) => text_or(&system.body, Phrase::Message),
        Some(Content::Notification(notice)) => {
            clean_body(&notice.body).map_or(BodyCopy::Generic(CopyKind::Notice), BodyCopy::Text)
        }
        Some(Content::Image(_) | Content::ImageGroup(_)) => BodyCopy::Placeholder(Phrase::Image),
        Some(Content::Video(_)) => BodyCopy::Placeholder(Phrase::Video),
        Some(Content::Audio(_)) => BodyCopy::Placeholder(Phrase::Voice),
        Some(Content::File(_)) => BodyCopy::Placeholder(Phrase::File),
        Some(Content::Location(_)) => BodyCopy::Placeholder(Phrase::Location),
        Some(Content::Card(_)) => BodyCopy::Placeholder(Phrase::Contact),
        Some(Content::LinkCard(_)) => BodyCopy::Placeholder(Phrase::Link),
        Some(Content::Sticker(_)) => BodyCopy::Placeholder(Phrase::Sticker),
        Some(Content::Emoji(_)) => BodyCopy::Placeholder(Phrase::Emoji),
        // 引用回复说的是回复本身；协议禁止引用里再套引用，这里也只看一层。
        Some(Content::Quote(quote)) => {
            match quote
                .current_content
                .as_ref()
                .and_then(|c| c.content.as_ref())
            {
                None | Some(Content::Quote(_)) => BodyCopy::Placeholder(Phrase::Message),
                current => content_body(current),
            }
        }
        Some(_) => BodyCopy::Placeholder(Phrase::Message),
    }
}

pub(super) fn message_requires_generic_push_display(
    message: &flare_im_core_protocol::common::Message,
) -> bool {
    let content_hidden = message
        .retention_state
        .as_ref()
        .and_then(|state| ContentVisibility::try_from(state.content_visibility).ok())
        .is_some_and(|visibility| {
            matches!(
                visibility,
                ContentVisibility::Hidden | ContentVisibility::Redacted | ContentVisibility::Purged
            )
        });
    content_hidden || message_has_e2ee_placeholder(message)
}
