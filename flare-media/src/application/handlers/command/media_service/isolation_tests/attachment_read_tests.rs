//! Signing a user's attachment through the message that carries it. The fake Storage Reader
//! returns the carrying message only for bob in app-a at `(chat-attachment, 7)`, the way the real
//! reader hides messages from non-participants, before a history floor or once hidden.
use super::*;
use flare_im_core_protocol::common::message_content::Content;
use flare_im_core_protocol::common::{
    ContentVisibility, FileContent, ForwardContent, ForwardItem, Message, MessageContent,
    MessageRetentionState, MessageStatus,
};
use std::sync::atomic::{AtomicUsize, Ordering};

const CHAT: &str = "chat-attachment";
const SEQ: i64 = 7;

struct CarryingReader {
    message: Option<Message>,
    unavailable: bool,
    calls: AtomicUsize,
}

#[async_trait::async_trait]
impl crate::domain::ports::MessageAttachmentReader for CarryingReader {
    async fn read_staff_message(&self, _: &Context, _: &str) -> Result<Option<Message>> {
        Ok(None)
    }

    async fn read_visible_message(
        &self,
        context: &Context,
        conversation_id: &str,
        seq: i64,
    ) -> Result<Option<Message>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if self.unavailable {
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::ServiceUnavailable,
                "reader unavailable"
            ));
        }
        let visible = context.app_id() == Some("app-a")
            && context.user_id() == Some("bob")
            && (conversation_id, seq) == (CHAT, SEQ);
        Ok(self.message.clone().filter(|_| visible))
    }
}

#[derive(Default)]
struct SigningObjects {
    signed: AtomicUsize,
}

#[async_trait::async_trait]
impl crate::domain::ports::MediaObjectRepository for SigningObjects {
    async fn put_object(&self, context: &UploadContext<'_>) -> Result<String> {
        Ok(format!("{}/{}", context.app_id, context.file_id))
    }
    async fn delete_object(&self, _: &str) -> Result<()> {
        Ok(())
    }
    async fn presign_object(&self, _: &str, _: i64) -> Result<String> {
        self.signed.fetch_add(1, Ordering::SeqCst);
        Ok("https://objects.test/private?proof=opaque-test".into())
    }
    fn base_url(&self) -> Option<String> {
        Some("https://unsigned.test".into())
    }
    fn cdn_base_url(&self) -> Option<String> {
        Some("https://unsigned-cdn.test".into())
    }
    fn use_presigned_urls(&self) -> bool {
        true
    }
    fn bucket_name(&self) -> Option<String> {
        Some("private-test".into())
    }
}

fn content(content: Content) -> Option<MessageContent> {
    Some(MessageContent {
        content: Some(content),
    })
}

fn file(id: &str) -> Option<MessageContent> {
    content(Content::File(FileContent {
        file_id: id.into(),
        ..Default::default()
    }))
}

/// Alice's upload, sent by `sender` at `(chat-attachment, 7)`.
fn carrying(sender: &str, body: Option<MessageContent>) -> Message {
    Message {
        conversation_id: CHAT.into(),
        conversation_seq: 7,
        sender_id: sender.into(),
        status: MessageStatus::Persisted as i32,
        content: body,
        ..Default::default()
    }
}

/// Alice uploads `attachment-file`; the service signs through counting objects and `reader`.
async fn signing(
    reader: Option<Message>,
    unavailable: bool,
) -> (Fixture, Arc<SigningObjects>, Arc<CarryingReader>) {
    let mut f = Fixture::new();
    let objects = Arc::new(SigningObjects::default());
    let reader = Arc::new(CarryingReader {
        message: reader,
        unavailable,
        calls: AtomicUsize::new(0),
    });
    f.service.object_repo = Some(objects.clone());
    f.service.message_reader = Some(reader.clone());
    attachment_fixture(&f).await;
    // The upload answers with a URL of its own; count only the reads under test.
    objects.signed.store(0, Ordering::SeqCst);
    (f, objects, reader)
}

async fn sign_through(f: &Fixture, user: &str, chat: &str, seq: i64) -> Result<PresignedUrl> {
    f.service
        .create_message_presigned_url(&ctx("app-a", user), "attachment-file", 60, chat, seq)
        .await
}

#[tokio::test]
async fn the_uploader_signs_with_or_without_a_reference_and_the_reader_is_not_asked() {
    let (f, objects, reader) = signing(None, false).await;
    let alice = ctx("app-a", "alice");
    f.service
        .create_presigned_url(&alice, "attachment-file", 60)
        .await
        .expect("uploader without a reference");
    sign_through(&f, "alice", "any-chat", 1)
        .await
        .expect("uploader with any well-formed reference");
    assert_eq!(reader.calls.load(Ordering::SeqCst), 0);
    assert_eq!(objects.signed.load(Ordering::SeqCst), 2);
}

/// Gate: some clients still send only the file id, so a read that names no carrying message keeps
/// the application policy. When every client names the message, this flips to a refusal.
#[tokio::test]
async fn a_read_naming_no_message_keeps_the_application_policy_until_every_client_names_one() {
    let (f, _, reader) = signing(None, false).await;
    assert!(
        f.service
            .create_presigned_url(&ctx("app-a", "carol"), "attachment-file", 60)
            .await
            .is_ok()
    );
    for denied in [ctx("app-b", "bob"), Context::root()] {
        assert!(
            f.service
                .create_presigned_url(&denied, "attachment-file", 60)
                .await
                .is_err()
        );
    }
    assert_eq!(reader.calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_visible_carrying_message_with_the_file_signs_for_another_member() {
    let (f, objects, reader) =
        signing(Some(carrying("alice", file("attachment-file"))), false).await;
    let url = sign_through(&f, "bob", CHAT, SEQ).await.unwrap();
    assert!(url.url.starts_with("https://objects.test/"));
    assert_eq!(reader.calls.load(Ordering::SeqCst), 1);
    assert_eq!(objects.signed.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn album_thumbnail_is_authorized_through_its_visible_message_and_forward() {
    // Wire payload from a sender: one full picture and its thumbnail at position zero.
    let album = content(Content::ImageGroup(
        prost::Message::decode(
            &b"\x0a\x0e\x3a\x0cfull-picture\x22\x13\x12\x11\x3a\x0fattachment-file"[..],
        )
        .unwrap(),
    ));
    let forward = content(Content::Forward(ForwardContent {
        items: vec![ForwardItem {
            content: album.clone(),
            ..Default::default()
        }],
        ..Default::default()
    }));
    for message in [
        carrying("alice", album.clone()),
        carrying("forwarder", forward),
    ] {
        let (f, objects, _) = signing(Some(message), false).await;
        sign_through(&f, "bob", CHAT, SEQ).await.unwrap();
        assert_eq!(
            sign_through(&f, "carol", CHAT, SEQ)
                .await
                .unwrap_err()
                .code(),
            Some(ErrorCode::PermissionDenied)
        );
        assert_eq!(objects.signed.load(Ordering::SeqCst), 1);
    }
    let mut invalid = album.unwrap();
    let Some(Content::ImageGroup(group)) = invalid.content.as_mut() else {
        unreachable!("test album");
    };
    group.thumbnails[0].image_index = 1;
    let (f, objects, _) = signing(Some(carrying("alice", Some(invalid))), false).await;
    assert_eq!(
        sign_through(&f, "bob", CHAT, SEQ).await.unwrap_err().code(),
        Some(ErrorCode::PermissionDenied)
    );
    assert_eq!(objects.signed.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_visible_carrying_message_without_the_file_is_refused() {
    let (f, objects, _) = signing(Some(carrying("alice", file("another-file"))), false).await;
    assert_eq!(
        sign_through(&f, "bob", CHAT, SEQ).await.unwrap_err().code(),
        Some(ErrorCode::PermissionDenied)
    );
    assert_eq!(objects.signed.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_message_the_reader_hides_is_refused_and_other_apps_learn_nothing() {
    let (f, objects, reader) =
        signing(Some(carrying("alice", file("attachment-file"))), false).await;
    // carol is not shown the message (non-member, before her floor, cleared or hidden);
    // bob names a sequence the reader does not return to him.
    for (user, seq) in [("carol", SEQ), ("bob", SEQ + 1)] {
        assert_eq!(
            sign_through(&f, user, CHAT, seq).await.unwrap_err().code(),
            Some(ErrorCode::PermissionDenied)
        );
    }
    assert_eq!(reader.calls.load(Ordering::SeqCst), 2);
    // Another app does not find the file at all, and its reader is never asked.
    let foreign = f
        .service
        .create_message_presigned_url(&ctx("app-b", "bob"), "attachment-file", 60, CHAT, SEQ)
        .await
        .unwrap_err();
    assert_eq!(foreign.code(), Some(ErrorCode::MessageNotFound));
    assert_eq!(reader.calls.load(Ordering::SeqCst), 2);
    for (chat, seq) in [("", SEQ), (CHAT, 0), (CHAT, i64::MAX)] {
        assert_eq!(
            sign_through(&f, "bob", chat, seq).await.unwrap_err().code(),
            Some(ErrorCode::InvalidParameter)
        );
    }
    assert_eq!(objects.signed.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn recalled_expired_and_redacted_carrying_messages_are_refused() {
    let live = carrying("alice", file("attachment-file"));
    let mut recalled = live.clone();
    recalled.status = MessageStatus::Recalled as i32;
    let mut expired = live.clone();
    expired.retention_state = Some(MessageRetentionState {
        lifecycle: flare_im_core_protocol::common::MessageRetentionLifecycle::Expired as i32,
        ..Default::default()
    });
    let mut redacted = live.clone();
    redacted.retention_state = Some(MessageRetentionState {
        content_visibility: ContentVisibility::Redacted as i32,
        ..Default::default()
    });
    for message in [recalled, expired, redacted] {
        let (f, objects, _) = signing(Some(message), false).await;
        assert_eq!(
            sign_through(&f, "bob", CHAT, SEQ).await.unwrap_err().code(),
            Some(ErrorCode::PermissionDenied)
        );
        assert_eq!(objects.signed.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn a_forward_by_someone_other_than_the_uploader_signs_through_its_item() {
    let forward = content(Content::Forward(ForwardContent {
        items: vec![ForwardItem {
            content: file("attachment-file"),
            ..Default::default()
        }],
        ..Default::default()
    }));
    let (f, objects, _) = signing(Some(carrying("carol", forward)), false).await;
    sign_through(&f, "bob", CHAT, SEQ).await.unwrap();
    assert_eq!(objects.signed.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn an_unavailable_or_missing_reader_fails_closed_without_signing() {
    let (mut f, objects, reader) =
        signing(Some(carrying("alice", file("attachment-file"))), true).await;
    assert_eq!(
        sign_through(&f, "bob", CHAT, SEQ).await.unwrap_err().code(),
        Some(ErrorCode::ServiceUnavailable)
    );
    assert_eq!(reader.calls.load(Ordering::SeqCst), 1);
    f.service.message_reader = None;
    assert_eq!(
        sign_through(&f, "bob", CHAT, SEQ).await.unwrap_err().code(),
        Some(ErrorCode::ServiceUnavailable)
    );
    assert_eq!(objects.signed.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn batch_resolves_each_message_reference_independently() {
    use crate::application::handlers::{FileUrlQuery, MediaQueryHandler};

    let (f, objects, reader) =
        signing(Some(carrying("alice", file("attachment-file"))), false).await;
    let reference = |seq| FileUrlQuery {
        file_id: "attachment-file".into(),
        conversation_id: CHAT.into(),
        message_seq: seq,
        expires_in: 600,
        ..Default::default()
    };
    let service = MediaService::new(
        Some(objects.clone()),
        Some(f.metadata.clone()),
        None,
        None,
        Some(f.sessions.clone()),
        Some(f.files.clone()),
        f.service.config.clone(),
    )
    .with_message_reader(reader.clone());
    let handler = MediaQueryHandler::new(Arc::new(service));
    let bob = ctx("app-a", "bob");
    let result = handler
        .handle_resolve_sdk_media_attachments(
            &bob,
            vec![reference(SEQ), reference(SEQ + 1), reference(0)],
        )
        .await
        .unwrap();
    assert_eq!(result.len(), 3);
    assert!(
        result[0]
            .as_ref()
            .unwrap()
            .url
            .starts_with("https://objects.test/")
    );
    assert_eq!(
        result[1].as_ref().unwrap_err().code(),
        Some(ErrorCode::PermissionDenied)
    );
    assert_eq!(
        result[2].as_ref().unwrap_err().code(),
        Some(ErrorCode::InvalidParameter)
    );
    assert_eq!(objects.signed.load(Ordering::SeqCst), 1);
    assert_eq!(reader.calls.load(Ordering::SeqCst), 2);

    let other_app = handler
        .handle_resolve_sdk_media_attachments(&ctx("app-b", "bob"), vec![reference(SEQ)])
        .await
        .unwrap();
    assert_eq!(
        other_app[0].as_ref().unwrap_err().code(),
        Some(ErrorCode::MessageNotFound)
    );
    assert_eq!(objects.signed.load(Ordering::SeqCst), 1);
    assert_eq!(reader.calls.load(Ordering::SeqCst), 2);

    for invalid in [vec![], vec![reference(SEQ); 51]] {
        assert_eq!(
            handler
                .handle_resolve_sdk_media_attachments(&bob, invalid)
                .await
                .unwrap_err()
                .code(),
            Some(ErrorCode::InvalidParameter),
        );
    }
    assert_eq!(objects.signed.load(Ordering::SeqCst), 1);
}
