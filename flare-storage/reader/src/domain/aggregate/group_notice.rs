//! 群通知的历史可见性：时间线上的群成员变动通知带着身份（谁进群、谁被移出、原始受众），
//! 名单由业务系统管理的群里，未获准看完整名单的读者只看到去掉身份的占位通知。

use flare_im_core_protocol_grpc_types::common::{
    ConversationType, MessageContent, message_content::Content,
};

const GROUP_NOTICE_EVENT_ID: &str = "flare.im.event_id";
const GROUP_NOTICE_EVENT_TYPE: &str = "flare.im.event_type";
pub(crate) const GROUP_NOTICE_AUDIENCE: &str = "flare.im.recipient_user_ids";

/// 能做群通知判断与裁剪的消息：领域消息与它的线上形状（会话事件里携带的消息）。
pub trait GroupNoticeCarrier: Send {
    fn conversation_type(&self) -> i32;
    fn channel_id(&self) -> &str;
    fn content(&self) -> Option<&MessageContent>;
    /// 发送者与内容，供裁剪时一起改写。
    fn sender_and_content(&mut self) -> (&mut String, Option<&mut MessageContent>);
}

macro_rules! group_notice_carrier {
    ($message:ty) => {
        impl GroupNoticeCarrier for $message {
            fn conversation_type(&self) -> i32 {
                self.conversation_type
            }
            fn channel_id(&self) -> &str {
                &self.channel_id
            }
            fn content(&self) -> Option<&MessageContent> {
                self.content.as_ref()
            }
            fn sender_and_content(&mut self) -> (&mut String, Option<&mut MessageContent>) {
                (&mut self.sender_id, self.content.as_mut())
            }
        }
    };
}

group_notice_carrier!(flare_im_core_contracts::message::Message);
group_notice_carrier!(flare_im_core_protocol_grpc_types::common::Message);

/// 群通知所在的群（channel）；不是群通知时为 `None`。
pub fn group_notice_channel(message: &dyn GroupNoticeCarrier) -> Option<&str> {
    let is_group = message.conversation_type() == ConversationType::Group as i32;
    match message.content()?.content.as_ref()? {
        Content::System(notice)
            if is_group
                && (notice.attributes.contains_key(GROUP_NOTICE_AUDIENCE)
                    || notice.event_kind.starts_with("group.member_")
                    || notice.event_kind == "group.owner_transferred") =>
        {
            Some(if message.channel_id().is_empty() {
                notice
                    .attributes
                    .get("group_id")
                    .map(String::as_str)
                    .unwrap_or_default()
            } else {
                message.channel_id()
            })
        }
        // A group notice names its audience; the notification type is the business's own.
        Content::Notification(notice)
            if notice.attributes.contains_key(GROUP_NOTICE_AUDIENCE)
                && (is_group || notice.attributes.contains_key("group_id")) =>
        {
            Some(
                notice
                    .attributes
                    .get("group_id")
                    .map(String::as_str)
                    .unwrap_or(message.channel_id()),
            )
        }
        _ => None,
    }
}

/// 按读者裁剪一条群通知：不许看身份时整条换成占位（保留序号与消息 ID）；许看时只把原始受众
/// 收窄到读者本人，读者不在受众里就去掉指向账号的事件标识。
pub fn protect_group_notice(
    message: &mut dyn GroupNoticeCarrier,
    viewer: Option<&str>,
    allow_identities: bool,
) {
    let (sender_id, content) = message.sender_and_content();
    let Some(content) = content.and_then(|content| content.content.as_mut()) else {
        return;
    };
    if !allow_identities {
        // Preserve sequence and message identity so history paging and gap detection still work.
        *sender_id = "system".into();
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

#[cfg(test)]
#[path = "group_notice_tests.rs"]
mod tests;
