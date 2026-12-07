//! `flare.capability.v1.AppNoticeService`：业务服务发布自己命名空间里的应用配置通知。
//!
//! 只认 Cell 签名的服务身份（`x-flare-ctx`，与 message ingest 同一把公钥集）；应用只取签名里的
//! （`*` 为全部应用），调用方元数据不起作用。没有验签器或没有通知通道时 fail closed（UNAVAILABLE）。

use std::sync::Arc;

use flare_im_core_contracts::app::normalize_app_id;
use flare_im_core_contracts::domain::app::is_valid_app_id;
use flare_im_core_protocol_grpc::capability::app_notice_service_server::AppNoticeService;
use flare_im_core_protocol_grpc::capability::{PublishAppNoticeRequest, PublishAppNoticeResponse};
use flare_im_core_service_kit::app_notice::ALL_APPS;
use flare_im_server_runtime::auth::{SignedActorType, SignedContextVerifier};
use flare_im_server_runtime::grpc::middleware::signed_context::{
    VerifiedContext, verify_signed_context_metadata,
};
use tonic::metadata::MetadataMap;
use tonic::{Request, Response, Status};

use crate::application::commands::app_notice::PublishAppNotice;
use crate::application::handlers::command::app_notice::{AppNoticeHandler, NoticeFailure};
use crate::domain::aggregate::NoticeDenied;

#[derive(Clone)]
pub struct AppNoticeGrpcServer {
    notices: Arc<AppNoticeHandler>,
    verifier: Option<SignedContextVerifier>,
}

impl AppNoticeGrpcServer {
    pub fn new(notices: Arc<AppNoticeHandler>, verifier: Option<SignedContextVerifier>) -> Self {
        Self { notices, verifier }
    }
}

/// 签名里的服务名与应用。
fn signed_service(
    metadata: &MetadataMap,
    verifier: Option<&SignedContextVerifier>,
) -> Result<(String, String), Status> {
    let verifier = verifier
        .ok_or_else(|| Status::unavailable("app notice identity verifier not configured"))?;
    let ctx = verify_signed_context_metadata(metadata, verifier)?;
    let claims = ctx
        .get_data::<VerifiedContext>()
        .and_then(|verified| verified.claims())
        .ok_or_else(|| Status::unauthenticated("signed service identity required"))?;
    if claims.actor_type != SignedActorType::Service {
        return Err(Status::permission_denied(
            "only services publish app notices",
        ));
    }
    let app = claims.app_id.trim();
    let canonical = app == ALL_APPS || (is_valid_app_id(app) && normalize_app_id(app) == app);
    if !canonical || app != claims.app_id {
        return Err(Status::permission_denied("non-canonical app identity"));
    }
    Ok((claims.actor_id.clone(), claims.app_id.clone()))
}

fn status(failure: NoticeFailure) -> Status {
    let reason = match failure {
        NoticeFailure::ChannelMissing => {
            return Status::unavailable("app notice channel not configured");
        }
        NoticeFailure::Unavailable(error) => return Status::unavailable(error.to_string()),
        NoticeFailure::Denied(reason) => reason,
    };
    match reason {
        NoticeDenied::InvalidTopic | NoticeDenied::InvalidVersion => {
            Status::invalid_argument(reason.to_string())
        }
        NoticeDenied::TopicNotPermitted | NoticeDenied::AppWideNotPermitted => {
            Status::permission_denied(reason.to_string())
        }
    }
}

#[tonic::async_trait]
impl AppNoticeService for AppNoticeGrpcServer {
    async fn publish(
        &self,
        request: Request<PublishAppNoticeRequest>,
    ) -> Result<Response<PublishAppNoticeResponse>, Status> {
        let (service, app) = signed_service(request.metadata(), self.verifier.as_ref())?;
        let body = request.into_inner();
        let outcome = self
            .notices
            .publish(&PublishAppNotice {
                service,
                app_id: app,
                topic: body.topic,
                version: body.version,
            })
            .await
            .map_err(status)?;
        Ok(Response::new(PublishAppNoticeResponse {
            accepted: outcome.accepted,
            current_version: outcome.current_version,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::aggregate::{NoticeOutcome, NoticePublishers};
    use crate::domain::ports::app_notice::AppNotices;
    use ed25519_dalek::SigningKey;
    use ed25519_dalek::pkcs8::{EncodePrivateKey, EncodePublicKey};
    use flare_im_server_runtime::{SignedContextIdentity, SignedContextSigner};
    use std::sync::Mutex;

    #[derive(Default)]
    struct Recorded {
        published: Mutex<Vec<(String, String, u64)>>,
        last: Mutex<u64>,
    }

    #[async_trait::async_trait]
    impl AppNotices for Recorded {
        async fn publish(
            &self,
            app_id: &str,
            topic: &str,
            version: u64,
        ) -> flare_im_server_runtime::error::Result<NoticeOutcome> {
            let mut last = self.last.lock().unwrap();
            if version <= *last {
                return Ok(NoticeOutcome {
                    accepted: false,
                    current_version: *last,
                });
            }
            *last = version;
            self.published
                .lock()
                .unwrap()
                .push((app_id.into(), topic.into(), version));
            Ok(NoticeOutcome {
                accepted: true,
                current_version: version,
            })
        }
    }

    fn keys(seed: u8) -> (SignedContextSigner, SignedContextVerifier) {
        let key = SigningKey::from_bytes(&[seed; 32]);
        let private = key.to_pkcs8_pem(Default::default()).unwrap();
        let public = key
            .verifying_key()
            .to_public_key_pem(Default::default())
            .unwrap();
        (
            SignedContextSigner::from_private_key(&private).unwrap(),
            SignedContextVerifier::from_public_key(&public).unwrap(),
        )
    }

    fn request(
        signer: &SignedContextSigner,
        actor_type: SignedActorType,
        actor: &str,
        app: &str,
        topic: &str,
        version: u64,
    ) -> Request<PublishAppNoticeRequest> {
        let token = signer
            .sign(&SignedContextIdentity::new(
                actor_type,
                actor,
                app,
                "req-notice",
            ))
            .unwrap();
        let mut request = Request::new(PublishAppNoticeRequest {
            topic: topic.into(),
            version,
        });
        request
            .metadata_mut()
            .insert("x-app-id", "forged".parse().unwrap());
        request
            .metadata_mut()
            .insert("x-flare-ctx", token.parse().unwrap());
        request
    }

    fn server(seed: u8) -> (Arc<Recorded>, AppNoticeGrpcServer, SignedContextSigner) {
        let (signer, verifier) = keys(seed);
        let recorded = Arc::new(Recorded::default());
        let server = AppNoticeGrpcServer::new(
            Arc::new(AppNoticeHandler::new(
                Some(recorded.clone() as Arc<dyn AppNotices>),
                NoticePublishers::parse("flare-im-bridge=im.,*").unwrap(),
            )),
            Some(verifier),
        );
        (recorded, server, signer)
    }

    #[tokio::test]
    async fn a_registered_service_publishes_its_topic_once_per_version() {
        let (recorded, server, signer) = server(61);
        let bridge = |version| {
            request(
                &signer,
                SignedActorType::Service,
                "flare-im-bridge",
                "app-a",
                "im.features",
                version,
            )
        };
        assert!(
            server
                .publish(bridge(3))
                .await
                .unwrap()
                .into_inner()
                .accepted
        );
        let replay = server.publish(bridge(3)).await.unwrap().into_inner();
        assert!(!replay.accepted);
        assert_eq!(replay.current_version, 3);
        assert_eq!(
            *recorded.published.lock().unwrap(),
            vec![("app-a".to_string(), "im.features".to_string(), 3)]
        );
        let wide = request(
            &signer,
            SignedActorType::Service,
            "flare-im-bridge",
            "*",
            "im.features",
            4,
        );
        assert!(server.publish(wide).await.unwrap().into_inner().accepted);
    }

    #[tokio::test]
    async fn users_other_namespaces_and_core_topics_are_denied() {
        let (recorded, server, signer) = server(62);
        let cases = [
            (
                SignedActorType::User,
                "alice",
                "app-a",
                "im.features",
                1,
                tonic::Code::PermissionDenied,
            ),
            (
                SignedActorType::Service,
                "flare-api-gateway",
                "app-a",
                "im.features",
                1,
                tonic::Code::PermissionDenied,
            ),
            (
                SignedActorType::Service,
                "flare-im-bridge",
                "app-a",
                "billing.plan",
                1,
                tonic::Code::PermissionDenied,
            ),
            (
                SignedActorType::Service,
                "flare-im-bridge",
                "app-a",
                "flare.plugin.catalog",
                1,
                tonic::Code::InvalidArgument,
            ),
            (
                SignedActorType::Service,
                "flare-im-bridge",
                "app-a",
                "im.features",
                0,
                tonic::Code::InvalidArgument,
            ),
        ];
        for (actor_type, actor, app, topic, version, code) in cases {
            let status = server
                .publish(request(&signer, actor_type, actor, app, topic, version))
                .await
                .unwrap_err();
            assert_eq!(status.code(), code, "{actor} {app:?} {topic} {version}");
        }
        assert!(recorded.published.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn unsigned_or_foreign_signatures_are_unauthenticated() {
        let (_, server, _) = server(63);
        let (other, _) = keys(64);
        let forged = request(
            &other,
            SignedActorType::Service,
            "flare-im-bridge",
            "app-a",
            "im.features",
            1,
        );
        assert_eq!(
            server.publish(forged).await.unwrap_err().code(),
            tonic::Code::Unauthenticated
        );
        let unsigned = Request::new(PublishAppNoticeRequest {
            topic: "im.features".into(),
            version: 1,
        });
        assert_eq!(
            server.publish(unsigned).await.unwrap_err().code(),
            tonic::Code::Unauthenticated
        );
    }
}
