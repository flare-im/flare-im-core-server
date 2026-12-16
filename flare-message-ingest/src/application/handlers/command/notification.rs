//! 收件箱通知（`inbox:<user_id>`）：每个收件人一条 Notification 消息，走普通摄入批量发送。
//! 收件箱不分配会话 seq、不进同步，通知只在线投递或交给离线推送。

use flare_im_core_contracts::Ctx;
use flare_im_core_contracts::constants::user_inbox::user_inbox_conversation_id;
use flare_im_core_protocol::common::{
    ConversationType, Message, MessageContent, MessageSource, MessageStatus, MessageType,
    message_content::Content,
};
use flare_im_server_runtime::error::Result;

use super::MessageIngestHandler;
use crate::application::commands::{
    SendMessageCommand, SendMessageOutcome, SendNotificationCommand,
};

impl MessageIngestHandler {
    /// 每条收件箱消息共有的部分（与收件人无关）：接口按它做一次发送授权。
    pub fn notification_envelope(cmd: &SendNotificationCommand) -> Message {
        let mut notice = cmd.notification.clone();
        // The inbox is not synced: a stored copy could never be read back, and it is never listed.
        notice.persistent = false;
        notice.show_in_list = false;
        notice.notify_all = false;
        notice.target_role_id.clear();
        notice.target_user_ids.clear();
        Message {
            // Ingest folds a retry per sender, conversation and client id: one key, one per inbox.
            client_msg_id: cmd.idempotency_key.clone(),
            sender_id: cmd.sender_id.clone(),
            source: MessageSource::System as i32,
            created_at: chrono::Utc::now().timestamp_millis(),
            conversation_type: ConversationType::Single as i32,
            message_type: MessageType::Notification as i32,
            status: MessageStatus::Sent as i32,
            content: Some(MessageContent {
                content: Some(Content::Notification(notice)),
            }),
            offline_push_info: cmd.offline_push_info.clone(),
            ..Default::default()
        }
    }

    /// 发给每个收件人，结果按收件人顺序返回。
    pub async fn send_notification(
        &self,
        ctx: &Ctx,
        cmd: SendNotificationCommand,
    ) -> Result<Vec<(String, Result<SendMessageOutcome>)>> {
        let commands = inbox_messages(&cmd)
            .into_iter()
            .map(|message| SendMessageCommand {
                conversation_id: message.conversation_id.clone(),
                message,
            })
            .collect();
        let results = self.batch_send_message(ctx, commands).await?;
        Ok(cmd.user_ids.into_iter().zip(results).collect())
    }
}

/// One inbox message per recipient, in command order.
fn inbox_messages(cmd: &SendNotificationCommand) -> Vec<Message> {
    let envelope = MessageIngestHandler::notification_envelope(cmd);
    cmd.user_ids
        .iter()
        .map(|user_id| {
            let mut message = envelope.clone();
            message.server_id = uuid::Uuid::new_v4().to_string();
            message.conversation_id = user_inbox_conversation_id(user_id);
            message.channel_id = user_id.clone();
            if message.client_msg_id.is_empty() {
                message.client_msg_id = uuid::Uuid::new_v4().to_string();
            }
            if let Some(MessageContent {
                content: Some(Content::Notification(notice)),
            }) = message.content.as_mut()
            {
                notice.target_user_ids = vec![user_id.clone()];
            }
            message
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use flare_im_core_protocol::common::{NotificationContent, OfflinePushInfo};

    #[test]
    fn each_recipient_gets_one_inbox_notice() {
        let cmd = SendNotificationCommand {
            sender_id: "integration".into(),
            user_ids: vec!["u1".into(), "u2".into()],
            idempotency_key: "event-1".into(),
            notification: NotificationContent {
                title: "t".into(),
                body: "b".into(),
                notification_type: "relation.request".into(),
                persistent: true,
                show_in_list: true,
                show_badge: true,
                notify_all: true,
                target_role_id: "r".into(),
                ..Default::default()
            },
            offline_push_info: Some(OfflinePushInfo {
                payload: "acme:requests".into(),
                ..Default::default()
            }),
        };
        let messages = inbox_messages(&cmd);
        assert_eq!(
            messages
                .iter()
                .map(|m| m.conversation_id.as_str())
                .collect::<Vec<_>>(),
            vec!["inbox:u1", "inbox:u2"]
        );
        for message in &messages {
            assert_eq!(message.sender_id, "integration");
            assert_eq!(message.client_msg_id, "event-1");
            assert_eq!(message.source, MessageSource::System as i32);
            assert_eq!(message.message_type, MessageType::Notification as i32);
            assert!(!message.server_id.is_empty());
            assert_eq!(
                message
                    .offline_push_info
                    .as_ref()
                    .map(|info| info.payload.as_str()),
                Some("acme:requests")
            );
            let Some(Content::Notification(notice)) =
                message.content.as_ref().and_then(|c| c.content.as_ref())
            else {
                panic!("not a notification");
            };
            assert!(!notice.persistent && !notice.show_in_list && notice.show_badge);
            assert!(!notice.notify_all && notice.target_role_id.is_empty());
            assert_eq!(notice.target_user_ids, vec![message.channel_id.clone()]);
        }
        let unkeyed = SendNotificationCommand {
            idempotency_key: String::new(),
            ..cmd
        };
        let messages = inbox_messages(&unkeyed);
        assert_ne!(messages[0].client_msg_id, messages[1].client_msg_id);
    }
}
