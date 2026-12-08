use std::{collections::HashMap, sync::Arc, time::Duration};

use axum::{
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use ed25519_dalek::{
    SigningKey,
    pkcs8::{EncodePrivateKey, EncodePublicKey},
};
use flare_im_core_protocol_grpc::{
    CORE_MANAGEMENT_HTTP_AUDIENCE, CORE_MANAGEMENT_HTTP_PURPOSE, FILE_DESCRIPTOR_SET,
    flare::gateway::v1::route::Audience,
    media::{
        AdminMessageAttachmentRequest, AdminMessageAttachmentUrl,
        media_admin_service_server::{MediaAdminService, MediaAdminServiceServer},
    },
    storage::{
        AdminMessage, AdminMessageDetail, AdminMessageDetailRequest, AdminMessageEventsPage,
        AdminMessageEventsRequest, AdminMessageExportRequest, AdminMessagePage,
        AdminMessageQueryRequest, AdminMessageWriteLedgerPage, AdminMessageWriteLedgerRequest,
        ExportMessagesResponse,
        storage_admin_service_server::{StorageAdminService, StorageAdminServiceServer},
    },
};
use flare_im_core_service_kit::staff_context::{management_rpc_layer, management_staff};
use flare_im_server_runtime::gateway::{
    AudienceConfig, Gateway,
    admission::{Budget, BudgetConfig},
    auth::{Issuer, SignedStaffProvider},
    routes::{Routes, descriptor_digest},
};
use flare_im_server_runtime::{
    SignedActorType, SignedContextIdentity, SignedContextSigner, auth::kid,
};
use serde_json::Value;
use tokio::net::TcpListener;
use tonic::{
    Request as RpcRequest, Response as RpcResponse, Status,
    transport::{Channel, Server},
};
use tower::{Layer, ServiceExt};

const STORAGE: &str = "flare.storage.v1.StorageAdminService";
const MEDIA: &str = "flare.media.v1.MediaAdminService";
const READ: &str = "core:messages:read";
const EXPORT: &str = "core:messages:export";
const ROOT: &str = "/api/v1/admin/messages";

#[derive(Clone)]
struct Owner;

fn staff<T>(request: &RpcRequest<T>, permission: &str) -> Result<(), Status> {
    let staff = management_staff(request, permission)?;
    assert_eq!(staff.app_id, "app-a");
    assert_eq!(staff.actor_id, "staff-a");
    assert!(request.metadata().get("x-app-id").is_none());
    assert!(request.metadata().get("x-flare-ctx").is_none());
    Ok(())
}

#[tonic::async_trait]
impl StorageAdminService for Owner {
    async fn get(
        &self,
        req: RpcRequest<AdminMessageDetailRequest>,
    ) -> Result<RpcResponse<AdminMessageDetail>, Status> {
        staff(&req, READ)?;
        let id = req.into_inner().message_id;
        if id == "missing" {
            return Err(Status::not_found("private database text"));
        }
        Ok(RpcResponse::new(AdminMessageDetail {
            message: Some(AdminMessage {
                server_id: id,
                conversation_seq: i64::MAX.to_string(),
                ..Default::default()
            }),
        }))
    }

    async fn search(
        &self,
        req: RpcRequest<AdminMessageQueryRequest>,
    ) -> Result<RpcResponse<AdminMessagePage>, Status> {
        staff(&req, READ)?;
        assert!(req.get_ref().conversation_id.is_some());
        Ok(RpcResponse::new(AdminMessagePage::default()))
    }

    async fn list_events(
        &self,
        req: RpcRequest<AdminMessageEventsRequest>,
    ) -> Result<RpcResponse<AdminMessageEventsPage>, Status> {
        staff(&req, READ)?;
        Ok(RpcResponse::new(AdminMessageEventsPage::default()))
    }

    async fn list_write_ledger(
        &self,
        req: RpcRequest<AdminMessageWriteLedgerRequest>,
    ) -> Result<RpcResponse<AdminMessageWriteLedgerPage>, Status> {
        staff(&req, READ)?;
        Ok(RpcResponse::new(AdminMessageWriteLedgerPage::default()))
    }

    async fn export(
        &self,
        req: RpcRequest<AdminMessageExportRequest>,
    ) -> Result<RpcResponse<ExportMessagesResponse>, Status> {
        staff(&req, EXPORT)?;
        assert_eq!(
            req.metadata().get("idempotency-key").unwrap(),
            "export-once"
        );
        Ok(RpcResponse::new(ExportMessagesResponse {
            export_task_id: "export-1".into(),
        }))
    }
}

#[tonic::async_trait]
impl MediaAdminService for Owner {
    async fn resolve_message_attachment(
        &self,
        req: RpcRequest<AdminMessageAttachmentRequest>,
    ) -> Result<RpcResponse<AdminMessageAttachmentUrl>, Status> {
        staff(&req, READ)?;
        let input = req.into_inner();
        assert_eq!(input.message_id, "m1");
        Ok(RpcResponse::new(AdminMessageAttachmentUrl {
            file_id: input.attachment_id,
            url: "https://objects.test/short".into(),
            expires_at: 1_760_000_000_000,
        }))
    }
}

async fn gateway() -> (axum::Router, SignedContextSigner) {
    let private = SigningKey::from_bytes(&[29; 32])
        .to_pkcs8_pem(Default::default())
        .unwrap();
    let (signer, verifier) = SignedContextSigner::local_pair(&private, kid::ADMIN_GATEWAY).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let channel = Channel::from_shared(format!("http://{}", listener.local_addr().unwrap()))
        .unwrap()
        .connect_lazy();
    let storage = management_rpc_layer(STORAGE, verifier.clone())
        .unwrap()
        .layer(StorageAdminServiceServer::new(Owner));
    let media = management_rpc_layer(MEDIA, verifier)
        .unwrap()
        .layer(MediaAdminServiceServer::new(Owner));
    tokio::spawn(async move {
        Server::builder()
            .add_service(storage)
            .add_service(media)
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener))
            .await
            .unwrap();
    });
    let key = SigningKey::from_bytes(&[30; 32]);
    let issuer =
        SignedContextSigner::from_private_key(&key.to_pkcs8_pem(Default::default()).unwrap())
            .unwrap()
            .with_kid("operator")
            .unwrap()
            .with_scope(CORE_MANAGEMENT_HTTP_AUDIENCE, CORE_MANAGEMENT_HTTP_PURPOSE)
            .unwrap();
    let provider = SignedStaffProvider::new(
        [Issuer {
            kid: "operator".into(),
            public_key: key
                .verifying_key()
                .to_public_key_pem(Default::default())
                .unwrap(),
            permission_prefixes: vec!["core:messages:".into()],
            apps: ["app-a".into()].into(),
            deployment_scope: false,
        }],
        CORE_MANAGEMENT_HTTP_AUDIENCE,
        CORE_MANAGEMENT_HTTP_PURPOSE,
    )
    .unwrap();
    let budget = |name| {
        Budget::new(
            name,
            BudgetConfig {
                max_in_flight: 4,
                requests_per_second: 100,
                burst: 100,
                failure_threshold: 5,
                open_for: Duration::from_secs(1),
            },
        )
        .unwrap()
    };
    let sent = Routes::load(FILE_DESCRIPTOR_SET, descriptor_digest(FILE_DESCRIPTOR_SET))
        .unwrap()
        .for_services(&[STORAGE, MEDIA]);
    let app = Gateway::new(
        sent,
        [(
            Audience::Staff,
            AudienceConfig {
                auth: Arc::new(provider),
                signer,
                upstreams: HashMap::from([
                    (STORAGE.into(), channel.clone()),
                    (MEDIA.into(), channel),
                ]),
                budgets: HashMap::from([
                    ("management_reads".into(), budget("management_reads")),
                    ("management_commands".into(), budget("management_commands")),
                ]),
            },
        )]
        .into(),
        vec![],
    )
    .unwrap()
    .router();
    (app, issuer)
}

async fn send(
    app: &axum::Router,
    method: &str,
    path: &str,
    token: Option<&str>,
    body: &str,
) -> (StatusCode, Value) {
    let mut request = Request::builder()
        .method(method)
        .uri(path)
        .header("x-app-id", "untrusted")
        .header("content-type", "application/json")
        .header("idempotency-key", "export-once")
        .header("x-audit-reason", "export-review");
    if let Some(token) = token {
        request = request.header("x-flare-ctx", token);
    }
    let response = app
        .clone()
        .oneshot(request.body(Body::from(body.to_owned())).unwrap())
        .await
        .unwrap();
    let status = response.status();
    if status.is_success() {
        assert_eq!(response.headers()["cache-control"], "no-store");
    }
    let value =
        serde_json::from_slice(&to_bytes(response.into_body(), 8192).await.unwrap()).unwrap();
    (status, value)
}

#[tokio::test]
async fn descriptor_routes_require_the_signed_method_path_permission_and_app() {
    let (app, issuer) = gateway().await;
    let sign = |method: &str, path: &str, permission: String, application: &str| {
        issuer
            .sign_http(
                &SignedContextIdentity::new(
                    SignedActorType::Staff,
                    "staff-a",
                    application,
                    "req-1",
                )
                .with_staff_grant(None, Some(permission), 1),
                method,
                path,
            )
            .unwrap()
    };
    for (method, tail, permission, body) in [
        ("GET", "/m1", READ, ""),
        ("GET", "/m1/attachments/f1", READ, ""),
        ("GET", "/m1/events", READ, ""),
        ("POST", "/query", READ, r#"{"conversation_id":"c1"}"#),
        (
            "POST",
            "/write-ledger/query",
            READ,
            r#"{"conversation_id":"c1"}"#,
        ),
        (
            "POST",
            "/export",
            EXPORT,
            r#"{"conversation_id":"c1","start_time":1,"end_time":2}"#,
        ),
    ] {
        let path = format!("{ROOT}{tail}");
        assert_eq!(
            send(&app, method, &path, None, body).await.0,
            StatusCode::UNAUTHORIZED
        );
        for (bad_path, code, app_id, expected) in [
            (
                "/api/v1/admin/stale",
                permission,
                "app-a",
                StatusCode::UNAUTHORIZED,
            ),
            (
                &path,
                "core:messages:unknown",
                "app-a",
                StatusCode::FORBIDDEN,
            ),
            (&path, permission, "app-b", StatusCode::FORBIDDEN),
        ] {
            let token = sign(method, bad_path, code.to_owned(), app_id);
            assert_eq!(
                send(&app, method, &path, Some(&token), body).await.0,
                expected,
                "{path}"
            );
        }
        let token = sign(method, &path, permission.to_owned(), "app-a");
        let (status, result) = send(&app, method, &path, Some(&token), body).await;
        assert_eq!(status, StatusCode::OK, "{path}: {result}");
        match tail {
            "/m1" => {
                assert_eq!(
                    result["data"]["message"]["conversation_seq"],
                    i64::MAX.to_string()
                );
                assert!(result["data"]["attachment"].is_null());
                let old = format!("{path}?attachment_id=f1");
                assert_eq!(
                    send(&app, method, &old, Some(&token), body).await.0,
                    StatusCode::BAD_REQUEST
                );
            }
            "/m1/attachments/f1" => assert_eq!(result["data"]["file_id"], "f1"),
            _ => {}
        }
    }
    let missing = format!("{ROOT}/missing");
    let token = sign("GET", &missing, READ.into(), "app-a");
    let (status, result) = send(&app, "GET", &missing, Some(&token), "").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(!result.to_string().contains("private database text"));
}
