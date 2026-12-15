use super::*;
use crate::application::commands::ReadBurnMessageCommand;
use crate::application::handlers::command::{MessageActionHandler, build_recall_event};
use crate::domain::ports::RetentionWriteRepository;
use flare_im_core_protocol::common::{
    ContentVisibility, MessageRetentionLifecycle, MessageRetentionState, MessageStatus, MessageType,
};
use std::collections::HashSet;

struct Pending(Mutex<HashSet<String>>);

#[async_trait::async_trait]
impl RetentionWriteRepository for Pending {
    async fn consume(
        &self,
        app: &str,
        conversation: &str,
        message: &str,
        user: &str,
    ) -> Result<Option<Vec<u8>>> {
        assert_eq!((app, message), ("app-a", "msg"));
        assert!(matches!(conversation, SINGLE_CHAT | "2-group-a"));
        Ok(self
            .0
            .lock()
            .unwrap()
            .remove(user)
            .then(|| b"body".to_vec()))
    }
    async fn revoke(
        &self,
        app: &str,
        conversation: &str,
        message: &str,
        reader: Option<&str>,
    ) -> Result<()> {
        assert_eq!((app, conversation, message), ("app-a", SINGLE_CHAT, "msg"));
        let mut recipients = self.0.lock().unwrap();
        if let Some(user) = reader {
            recipients.remove(user);
        } else {
            recipients.clear();
        }
        Ok(())
    }
}

fn retained(kind: MessageType) -> Message {
    let now = chrono::Utc::now().timestamp_millis();
    let deadline = now + 86_400_000;
    let mut policy = flare_im_core_contracts::message::burn_after_read_policy(
        Some(if kind == MessageType::Text { 10 } else { 0 }),
        Some(deadline),
    );
    policy.visibility_after_expiration = ContentVisibility::Purged.into();
    Message {
        server_id: "msg".into(),
        conversation_id: SINGLE_CHAT.into(),
        message_type: kind.into(),
        sender_id: "peer".into(),
        conversation_seq: 1,
        created_at: now,
        status: MessageStatus::Persisted.into(),
        retention_policy: Some(policy),
        retention_state: Some(MessageRetentionState {
            lifecycle: MessageRetentionLifecycle::Active.into(),
            content_visibility: ContentVisibility::Hidden.into(),
            expire_at: Some(deadline),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn with_grants(message: Message, readers: &[&str]) -> (Harness, Arc<Pending>) {
    let mut harness = Harness::with_messages(vec![message]);
    let store = Arc::new(Pending(Mutex::new(
        readers.iter().map(|id| id.to_string()).collect(),
    )));
    Arc::get_mut(&mut harness.handler.event_domain_service)
        .unwrap()
        .retention = Some(store.clone());
    (harness, store)
}

fn open() -> ReadBurnMessageCommand {
    ReadBurnMessageCommand {
        message_id: "msg".into(),
        conversation_id: SINGLE_CHAT.into(),
    }
}

#[tokio::test]
async fn retention_two_devices_get_one_body_and_no_global_burn_or_receipt() {
    for kind in [MessageType::Image, MessageType::Text] {
        let (h, pending) = with_grants(retained(kind), &["reader"]);
        let handler = MessageActionHandler::new(Arc::new(h.handler.clone()));
        let first = ctx("one");
        let second = ctx("two");
        let (a, b) = tokio::join!(
            handler.read_burn_message(&first, open()),
            handler.read_burn_message(&second, open())
        );
        let [mut first, mut second] = [a.unwrap(), b.unwrap()];
        if first.content.is_empty() {
            std::mem::swap(&mut first, &mut second);
        }
        assert_eq!(first.content, b"body");
        assert_eq!(
            first.state.lifecycle(),
            MessageRetentionLifecycle::Scheduled
        );
        assert_eq!(first.state.first_triggered_at, Some(first.server_time_ms));
        if kind == MessageType::Text {
            assert_eq!(first.state.expire_at, Some(first.server_time_ms + 10_000));
        } else {
            assert!(first.state.expire_at.unwrap() > first.server_time_ms + 10_000);
        }
        assert!(second.content.is_empty());
        assert_eq!(second.state.lifecycle(), MessageRetentionLifecycle::Expired);
        assert!(pending.0.lock().unwrap().is_empty());
        assert!(h.published().is_empty());
        assert_eq!(h.allocated_seqs(), 0);
        let online = h.push.online.lock().unwrap();
        assert_eq!(online.len(), 1);
        let (event, recipients) = &online[0];
        assert_eq!(recipients, &["reader"]);
        assert_eq!(event.conversation_id, SINGLE_CHAT);
        assert_eq!(event.conversation_seq, 0);
        assert!(!event.event_id.is_empty());
        let Some(flare_im_core_protocol::common::event::Payload::RetentionExpired(expired)) =
            &event.payload
        else {
            panic!("expected a private expiry");
        };
        assert!(expired.reader_id.is_none());
        assert_eq!(expired.server_msg_id, "msg");
        assert_eq!(expired.conversation_id, SINGLE_CHAT);
        let state = expired.state.as_ref().unwrap();
        assert!(state.triggered_by_user_id.is_none());
        assert_eq!(state.lifecycle(), MessageRetentionLifecycle::Expired);
        assert_eq!(state.content_visibility(), ContentVisibility::Purged);
        assert_eq!(state.expired_at, Some(expired.expired_at));
        assert!(expired.expired_at > 1_000_000_000_000);
    }
}

#[tokio::test]
async fn retention_each_group_recipient_can_spend_only_their_own_grant() {
    let (h, pending) = with_grants(
        Message {
            conversation_id: "2-group-a".into(),
            conversation_type: flare_im_core_protocol::common::ConversationType::Group.into(),
            sender_id: "author".into(),
            ..retained(MessageType::Image)
        },
        &["reader", "peer"],
    );
    let handler = MessageActionHandler::new(Arc::new(h.handler));
    let command = || ReadBurnMessageCommand {
        conversation_id: "2-group-a".into(),
        ..open()
    };
    let first = handler
        .read_burn_message(&ctx("one"), command())
        .await
        .unwrap();
    assert_eq!(first.content, b"body");
    let retry = handler
        .read_burn_message(&ctx("two"), command())
        .await
        .unwrap();
    assert!(retry.content.is_empty());
    assert_eq!(retry.state.lifecycle(), MessageRetentionLifecycle::Expired);
    assert!(pending.0.lock().unwrap().contains("peer"));
    let other = handler
        .read_burn_message(&ctx_as("three", "peer"), command())
        .await
        .unwrap();
    assert_eq!(other.content, b"body");
    assert!(pending.0.lock().unwrap().is_empty());
    let online = h.push.online.lock().unwrap();
    assert_eq!(online.len(), 2);
    assert_eq!(online[0].1, ["reader"]);
    assert_eq!(online[1].1, ["peer"]);
    assert_ne!(online[0].0.event_id, online[1].0.event_id);
}

#[tokio::test]
async fn retention_notification_outage_does_not_hide_or_reissue_the_grant() {
    for stall in [false, true] {
        let (h, pending) = with_grants(retained(MessageType::Text), &["reader"]);
        h.push.fail_publish.store(true, Ordering::SeqCst);
        h.push.stall_online.store(stall, Ordering::SeqCst);
        let handler = MessageActionHandler::new(Arc::new(h.handler));
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            handler.read_burn_message(&ctx("read"), open()),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(result.content, b"body");
        assert!(pending.0.lock().unwrap().is_empty());
        let replay = handler
            .read_burn_message(&ctx("retry"), open())
            .await
            .unwrap();
        assert!(replay.content.is_empty());
        assert_eq!(h.push.online.lock().unwrap().len(), 1);
    }
}

#[tokio::test]
async fn retention_unknown_target_and_missing_grant_do_not_send_an_expiry() {
    let (h, _) = with_grants(retained(MessageType::Image), &["peer"]);
    let handler = MessageActionHandler::new(Arc::new(h.handler));
    let missing = ReadBurnMessageCommand {
        message_id: "missing".into(),
        ..open()
    };
    assert!(
        handler
            .read_burn_message(&ctx("unknown"), missing)
            .await
            .is_err()
    );
    assert!(
        handler
            .read_burn_message(&ctx("missing"), open())
            .await
            .unwrap()
            .content
            .is_empty()
    );
    assert!(h.push.online.lock().unwrap().is_empty());
}

#[tokio::test]
async fn retention_refuses_inconsistent_deadlines_and_does_not_spend_an_expired_grant() {
    let mut inconsistent = retained(MessageType::Image);
    inconsistent.retention_policy.as_mut().unwrap().expire_at = Some(1);
    let (h, pending) = with_grants(inconsistent, &["reader"]);
    let handler = MessageActionHandler::new(Arc::new(h.handler));
    assert!(
        handler
            .read_burn_message(&ctx("mismatch"), open())
            .await
            .is_err()
    );
    assert!(pending.0.lock().unwrap().contains("reader"));
    let mut deadline = retained(MessageType::Text);
    deadline.retention_policy.as_mut().unwrap().expire_at = Some(1);
    deadline.retention_state.as_mut().unwrap().expire_at = Some(1);
    let (h, pending) = with_grants(deadline, &["reader"]);
    let handler = MessageActionHandler::new(Arc::new(h.handler));
    let expired = handler
        .read_burn_message(&ctx("expired"), open())
        .await
        .unwrap();
    assert!(expired.content.is_empty());
    assert_eq!(
        expired.state.lifecycle(),
        MessageRetentionLifecycle::Expired
    );
    assert!(pending.0.lock().unwrap().contains("reader"));
    assert!(h.push.online.lock().unwrap().is_empty());
}

#[tokio::test]
async fn retention_grant_requires_signed_user_membership_visible_row_and_matching_conversation() {
    let (h, pending) = with_grants(retained(MessageType::Text), &["reader"]);
    let handler = MessageActionHandler::new(Arc::new(h.handler));
    for actor in [
        ctx_as("r", "stranger"),
        ctx_as("s", "peer"),
        system_ctx("svc"),
    ] {
        assert!(handler.read_burn_message(&actor, open()).await.is_err());
    }
    let wrong = ReadBurnMessageCommand {
        conversation_id: "other".into(),
        ..open()
    };
    assert!(handler.read_burn_message(&ctx("m"), wrong).await.is_err());
    assert!(h.push.online.lock().unwrap().is_empty());
    assert_eq!(pending.0.lock().unwrap().len(), 1);
    for row in [
        Message {
            status: MessageStatus::Recalled.into(),
            ..retained(MessageType::Text)
        },
        Message {
            status: MessageStatus::Deleted.into(),
            ..retained(MessageType::Text)
        },
        Message {
            conversation_seq: 0,
            ..retained(MessageType::Text)
        },
    ] {
        let (h, store) = with_grants(row, &["reader"]);
        let handler = MessageActionHandler::new(Arc::new(h.handler));
        assert!(
            handler
                .read_burn_message(&ctx("denied"), open())
                .await
                .is_err()
        );
        assert_eq!(store.0.lock().unwrap().len(), 1);
    }
}

#[tokio::test]
async fn retention_recall_revokes_pending_access_before_projection_catches_up() {
    let (h, pending) = with_grants(retained(MessageType::Text), &["reader"]);
    let event = build_recall_event(SINGLE_CHAT, "msg", None);
    assert!(
        h.handler
            .handle_event(&ctx("wrong"), event.clone())
            .await
            .is_err()
    );
    assert_eq!(pending.0.lock().unwrap().len(), 1);
    h.handler
        .handle_event(&ctx_as("authorized", "peer"), event)
        .await
        .unwrap();
    let handler = MessageActionHandler::new(Arc::new(h.handler));
    let reply = handler
        .read_burn_message(&ctx("late"), open())
        .await
        .unwrap();
    assert!(reply.content.is_empty());
    assert_eq!(reply.state.lifecycle(), MessageRetentionLifecycle::Expired);
}
