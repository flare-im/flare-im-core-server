//! Signed gRPC and real offline S3 presigning. Visibility, object I/O and codec use test ports.
use super::*;
use crate::domain::ports::{Renderer, VariantStore};
use crate::domain::{
    UploadContext,
    image_variant::*,
    ports::{MediaObjectRepository, MessageAttachmentReader},
};
use flare_im_core_protocol::common::{
    ImageContent, ImageInfo, Message, MessageContent, MessageStatus, MessageType,
    message_content::Content,
};
use flare_im_core_protocol_grpc::media::{
    MessageImageVariantRequest, media_user_service_client::MediaUserServiceClient,
    resolve_message_image_variant_response::Outcome,
};
use flare_im_server_runtime::error::Result;
use std::sync::{
    Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
};

#[derive(Default)]
struct Ports {
    version: AtomicUsize,
    first: Mutex<Option<Context>>,
    reads: AtomicUsize,
    second_checks: AtomicUsize,
    dropped: tokio::sync::Notify,
    hidden: AtomicBool,
    renders: AtomicUsize,
    heads: AtomicUsize,
    follower: tokio::sync::Notify,
    action: AtomicUsize,
    objects: Mutex<HashMap<String, Details>>,
    entered: tokio::sync::Notify,
    resume: tokio::sync::Notify,
}

#[async_trait::async_trait]
impl MessageAttachmentReader for Ports {
    async fn read_staff_message(&self, _: &Context, _: &str) -> Result<Option<Message>> {
        unreachable!()
    }
    async fn read_visible_message(
        &self,
        ctx: &Context,
        chat: &str,
        seq: i64,
    ) -> Result<Option<Message>> {
        if ctx.user_id() == Some("second") {
            self.second_checks.fetch_add(1, SeqCst);
        }
        if ctx.user_id() == Some("member") {
            *self.first.lock().unwrap() = Some(ctx.clone());
        }
        if ctx.app_id() != Some("app-a")
            || !matches!(ctx.user_id(), Some("member" | "second"))
            || self.hidden.load(SeqCst)
            || chat != "chat"
            || seq != 7
        {
            return Ok(None);
        }
        Ok(Some(Message {
            conversation_id: "chat".into(),
            conversation_seq: 7,
            sender_id: "owner".into(),
            status: MessageStatus::Persisted as i32,
            message_type: MessageType::Image as i32,
            content: Some(MessageContent {
                content: Some(Content::Image(ImageContent {
                    source: Some(ImageInfo {
                        image_id: "photo".into(),
                        ..Default::default()
                    }),
                    ..Default::default()
                })),
            }),
            ..Default::default()
        }))
    }
}

#[async_trait::async_trait]
impl MediaObjectRepository for Ports {
    fn variants(&self) -> Option<&dyn VariantStore> {
        Some(self)
    }
    async fn put_object(&self, _: &UploadContext<'_>) -> Result<String> {
        unreachable!()
    }
    async fn delete_object(&self, _: &str) -> Result<()> {
        unreachable!()
    }
    async fn presign_object(&self, _: &str, _: i64) -> Result<String> {
        unreachable!()
    }
    fn base_url(&self) -> Option<String> {
        None
    }
    fn cdn_base_url(&self) -> Option<String> {
        None
    }
    fn use_presigned_urls(&self) -> bool {
        true
    }
}

#[async_trait::async_trait]
impl VariantStore for Ports {
    async fn source(&self, app: &str, file: &MediaFileMetadata) -> Result<Source> {
        Source::new(
            app,
            file,
            "test",
            Revision::Version(self.version.load(SeqCst).to_string()),
            4,
        )
    }
    async fn inspect(&self, s: &Source) -> Result<Option<Details>> {
        let found = self.objects.lock().unwrap().get(&s.digest).copied();
        if self.heads.fetch_add(1, SeqCst) == 3 {
            self.follower.notify_one();
        }
        Ok(found)
    }
    async fn read(&self, _: &Source) -> Result<Vec<u8>> {
        self.reads.fetch_add(1, SeqCst);
        Ok(vec![0; 4])
    }
    async fn publish(&self, s: &Source, output: Rendered) -> Result<()> {
        if self.action.load(SeqCst) == 4 {
            return Err(unavailable());
        }
        assert!(
            self.objects
                .lock()
                .unwrap()
                .insert(s.digest.clone(), output.details)
                .is_none()
        );
        Ok(())
    }
    async fn sign(
        &self,
        s: &Source,
        details: Details,
        authorized_until: chrono::DateTime<chrono::Utc>,
    ) -> Result<Ticket> {
        crate::infrastructure::adapters::object_store_s3::app_key_tests::store_at(
            "https://objects.test",
        )
        .sign(s, details, authorized_until)
        .await
    }
}

#[async_trait::async_trait]
impl Renderer for Ports {
    async fn render(&self, _: Vec<u8>) -> Result<Rendered> {
        self.renders.fetch_add(1, SeqCst);
        match self.action.load(SeqCst) {
            1 => {
                self.hidden.store(true, SeqCst);
            }
            2 => {
                self.version.fetch_add(1, SeqCst);
            }
            3 => return Err(invalid_image()),
            5 => {
                struct OnDrop<'a>(&'a tokio::sync::Notify);
                impl Drop for OnDrop<'_> {
                    fn drop(&mut self) {
                        self.0.notify_one();
                    }
                }
                let _guard = OnDrop(&self.dropped);
                self.entered.notify_one();
                self.resume.notified().await;
            }
            _ => {}
        }
        Ok(Rendered {
            details: Details {
                source_width: 8001,
                source_height: 5000,
                width: 2560,
                height: 1600,
                size: 4,
            },
            png: vec![0; 4].into(),
        })
    }
}

async fn fixture() -> (Harness, Arc<Ports>) {
    let ports = Arc::new(Ports::default());
    let h = serve_with_ports(Some(ports.clone()), vec![], vec![], |s| {
        s.with_message_reader(ports.clone())
            .with_renderer(ports.clone())
    })
    .await;
    h.metadata
        .save_metadata(
            &Context::root().with_app_id("app-a"),
            &MediaFileMetadata {
                file_id: "photo".into(),
                owner_id: Some("owner".into()),
                status: MediaAssetStatus::Active,
                file_size: 4,
                storage_path: Some("app-a/photo".into()),
                storage_bucket: Some("media".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    (h, ports)
}

fn request(h: &Harness) -> Request<MessageImageVariantRequest> {
    raw(
        MessageImageVariantRequest {
            file_id: "photo".into(),
            conversation_id: "chat".into(),
            message_seq: 7,
            profile: 1,
        },
        Some(&token(&h.signer, SignedActorType::User, "app-a", "member")),
        "other",
        "impostor",
    )
}

#[tokio::test]
async fn signed_member_prepares_once_and_cache_never_bypasses_visibility() {
    let (h, ports) = fixture().await;
    let mut client = MediaUserServiceClient::new(h.channel.clone());
    let missing = client
        .resolve_message_image_variant(request(&h))
        .await
        .unwrap();
    assert!(matches!(
        missing.into_inner().outcome,
        Some(Outcome::Missing(_))
    ));
    assert_eq!(ports.renders.load(SeqCst), 0);
    ports.action.store(5, SeqCst);
    let mut other = client.clone();
    let first = request(&h);
    let task = tokio::spawn(async move { other.prepare_message_image_variant(first).await });
    tokio::time::timeout(std::time::Duration::from_secs(3), ports.entered.notified())
        .await
        .unwrap();
    let another = client.prepare_message_image_variant(request(&h));
    let (reply, ()) = tokio::join!(another, async {
        tokio::time::timeout(std::time::Duration::from_secs(3), ports.follower.notified())
            .await
            .unwrap();
        ports.action.store(0, SeqCst);
        ports.resume.notify_one();
    });
    assert!(
        reply.unwrap().into_inner().prepared && task.await.unwrap().unwrap().into_inner().prepared
    );
    assert_eq!(ports.renders.load(SeqCst), 1);
    let reply = client
        .resolve_message_image_variant(request(&h))
        .await
        .unwrap();
    assert_eq!(reply.metadata().get("cache-control").unwrap(), "no-store");
    assert!(
        matches!(reply.into_inner().outcome,Some(Outcome::Ready(r)) if r.width==2560 && r.height==1600)
    );
    for (actor, app, id) in [
        (SignedActorType::User, "app-b", "member"),
        (SignedActorType::User, "app-a", "owner"),
        (SignedActorType::Staff, "app-a", "member"),
    ] {
        let req = raw(
            request(&h).into_inner(),
            Some(&token(&h.signer, actor, app, id)),
            "app-a",
            "member",
        );
        assert_eq!(
            client
                .resolve_message_image_variant(req)
                .await
                .unwrap_err()
                .code(),
            Code::PermissionDenied
        );
    }
    let req = raw(request(&h).into_inner(), None, "app-a", "member");
    assert_eq!(
        client
            .prepare_message_image_variant(req)
            .await
            .unwrap_err()
            .code(),
        Code::Unauthenticated
    );
    for profile in [0, 9] {
        let mut req = request(&h);
        req.get_mut().profile = profile;
        assert_eq!(
            client
                .prepare_message_image_variant(req)
                .await
                .unwrap_err()
                .code(),
            Code::InvalidArgument
        );
    }
    for (chat, seq) in [("wrong", 7), ("chat", 8)] {
        let mut req = request(&h);
        req.get_mut().conversation_id = chat.into();
        req.get_mut().message_seq = seq;
        assert_eq!(
            client
                .prepare_message_image_variant(req)
                .await
                .unwrap_err()
                .code(),
            Code::PermissionDenied
        );
    }
    ports.hidden.store(true, SeqCst);
    assert_eq!(
        client
            .resolve_message_image_variant(request(&h))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    ports.hidden.store(false, SeqCst);
    ports.version.store(1, SeqCst);
    assert!(matches!(
        client
            .resolve_message_image_variant(request(&h))
            .await
            .unwrap()
            .into_inner()
            .outcome,
        Some(Outcome::Missing(_))
    ));
}

#[tokio::test]
async fn short_signed_login_bounds_both_s3_and_the_reported_expiry() {
    let (h, _) = fixture().await;
    let mut client = MediaUserServiceClient::new(h.channel.clone());
    client
        .prepare_message_image_variant(request(&h))
        .await
        .unwrap();
    let until = chrono::Utc::now().timestamp() + 10;
    let caller = SignedContextIdentity::new(SignedActorType::User, "member", "app-a", "short");
    let signed = h.signer.sign_until(&caller, until as u64).unwrap();
    let request = raw(request(&h).into_inner(), Some(&signed), "app-a", "member");
    let result = client
        .resolve_message_image_variant(request)
        .await
        .unwrap()
        .into_inner();
    let Some(Outcome::Ready(ready)) = result.outcome else {
        panic!("missing prepared variant")
    };
    let url = url::Url::parse(&ready.url).unwrap();
    let query: HashMap<_, _> = url.query_pairs().into_owned().collect();
    let date =
        chrono::NaiveDateTime::parse_from_str(&query["X-Amz-Date"], "%Y%m%dT%H%M%SZ").unwrap();
    let ttl: i64 = query["X-Amz-Expires"].parse().unwrap();
    assert!((1..=10).contains(&ttl));
    assert_eq!(date.and_utc().timestamp() + ttl, until);
    assert_eq!(ready.expires_at.unwrap().seconds, until);
}

#[tokio::test]
async fn last_waiter_cancels_render_without_publication_and_releases_slot() {
    let (h, ports) = fixture().await;
    let mut client = MediaUserServiceClient::new(h.channel.clone());
    ports.action.store(5, SeqCst);
    let mut other = client.clone();
    let req = request(&h);
    let task = tokio::spawn(async move { other.prepare_message_image_variant(req).await });
    let limit = std::time::Duration::from_secs(3);
    tokio::time::timeout(limit, ports.entered.notified())
        .await
        .unwrap();
    ports.first.lock().unwrap().take().unwrap().cancel();
    tokio::time::timeout(limit, task)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    tokio::time::timeout(limit, ports.dropped.notified())
        .await
        .unwrap();
    assert!(ports.objects.lock().unwrap().is_empty());
    ports.action.store(0, SeqCst);
    assert!(
        client
            .prepare_message_image_variant(request(&h))
            .await
            .unwrap()
            .into_inner()
            .prepared
    );
    assert_eq!(ports.renders.load(SeqCst), 2);
}

#[tokio::test]
async fn first_cancellation_keeps_the_same_render_for_a_live_signed_waiter() {
    after_first_cancels(false).await;
}

#[tokio::test]
async fn revoked_survivor_cannot_publish_the_shared_bytes() {
    after_first_cancels(true).await;
}

async fn after_first_cancels(revoke: bool) {
    let (h, ports) = fixture().await;
    let mut client = MediaUserServiceClient::new(h.channel.clone());
    client
        .resolve_message_image_variant(request(&h))
        .await
        .unwrap();
    ports.action.store(5, SeqCst);
    let mut first_client = client.clone();
    let first = request(&h);
    let task = tokio::spawn(async move { first_client.prepare_message_image_variant(first).await });
    let limit = std::time::Duration::from_secs(3);
    tokio::time::timeout(limit, ports.entered.notified())
        .await
        .unwrap();
    let second = raw(
        request(&h).into_inner(),
        Some(&token(&h.signer, SignedActorType::User, "app-a", "second")),
        "app-a",
        "second",
    );
    let waiter = tokio::spawn(async move { client.prepare_message_image_variant(second).await });
    tokio::time::timeout(limit, ports.follower.notified())
        .await
        .unwrap();
    ports.first.lock().unwrap().take().unwrap().cancel();
    tokio::time::timeout(limit, task)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    ports.hidden.store(revoke, SeqCst);
    ports.resume.notify_one();
    let result = tokio::time::timeout(limit, waiter).await.unwrap().unwrap();
    if revoke {
        assert_eq!(result.unwrap_err().code(), Code::PermissionDenied);
    } else {
        assert!(result.unwrap().into_inner().prepared);
    }
    assert_eq!(ports.renders.load(SeqCst), 1);
    assert_eq!(ports.reads.load(SeqCst), 1);
    assert_eq!(ports.second_checks.load(SeqCst), 3);
    assert_eq!(ports.objects.lock().unwrap().len(), usize::from(!revoke));
}

#[tokio::test]
async fn revocation_replacement_codec_and_put_failures_publish_nothing() {
    let (h, ports) = fixture().await;
    let mut client = MediaUserServiceClient::new(h.channel.clone());
    for action in 1..=4 {
        ports.action.store(action, SeqCst);
        client
            .prepare_message_image_variant(request(&h))
            .await
            .unwrap_err();
        assert!(ports.objects.lock().unwrap().is_empty());
        ports.hidden.store(false, SeqCst);
    }
    ports.action.store(0, SeqCst);
    assert!(
        client
            .prepare_message_image_variant(request(&h))
            .await
            .unwrap()
            .into_inner()
            .prepared
    );
    assert_eq!(ports.objects.lock().unwrap().len(), 1);
}
