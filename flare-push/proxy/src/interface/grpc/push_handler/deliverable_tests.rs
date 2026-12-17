//! 登记和查询推送绑定的用户路由带上 `deliverable`，按签名里的应用读状态文件；内部 RPC 不带。

use std::path::PathBuf;

use ed25519_dalek::SigningKey;
use ed25519_dalek::pkcs8::{EncodePrivateKey, EncodePublicKey};
use flare_im_core_contracts::{Ctx, DevicePushToken};
use flare_im_core_protocol_grpc::push::push_user_service_server::PushUserService;
use flare_im_core_protocol_grpc::push::{
    UserInspectDeviceBindingRequest, UserRegisterDeviceTokenRequest,
};
use flare_im_server_runtime::{SignedContextIdentity, SignedContextSigner, SignedContextVerifier};

use super::*;
use crate::domain::PushSubmission;
use crate::domain::aggregate::device_binding::{BindingError, BindingView, RevocationScope};
use crate::domain::aggregate::push_trace::{PushTraceRead, TraceReadUnavailable};
use crate::domain::ports::{
    DeviceBindingRegistry, PushEnqueuePort, PushTaskStatusPort, PushTaskStatusRecorder,
    PushTraceReader,
};
use crate::infrastructure::adapters::PushStatusFile;
use flare_im_core_contracts::domain::device_handoff::DeviceHandoff;
use flare_im_server_runtime::error::Result as FlareResult;

/// 登记总是成功、查询总是 active 的替身；其余端口不在这条路径上。
struct Accepting;

#[async_trait::async_trait]
impl PushEnqueuePort for Accepting {
    async fn publish_push(&self, _: &Ctx, _: &PushSubmission) -> FlareResult<()> {
        Ok(())
    }
    async fn publish_device_handoff(&self, _: &Ctx, _: &DeviceHandoff) -> FlareResult<()> {
        Ok(())
    }
}

#[async_trait::async_trait]
impl PushTaskStatusRecorder for Accepting {
    async fn save_task_status(&self, _: &str, _: &str, _: &str) -> FlareResult<()> {
        Ok(())
    }
}

#[async_trait::async_trait]
impl PushTaskStatusPort for Accepting {
    async fn get_task_status(&self, _: &str, _: &str) -> FlareResult<Option<String>> {
        Ok(None)
    }
}

#[async_trait::async_trait]
impl PushTraceReader for Accepting {
    async fn trace(
        &self,
        _: &str,
        _: &str,
        _: &str,
    ) -> Result<Option<PushTraceRead>, TraceReadUnavailable> {
        Ok(None)
    }
    async fn recent(
        &self,
        _: &str,
        _: &str,
        _: usize,
    ) -> Result<Vec<PushTraceRead>, TraceReadUnavailable> {
        Ok(Vec::new())
    }
}

#[async_trait::async_trait]
impl crate::domain::ports::PushHealthReader for Accepting {
    async fn buckets(
        &self,
        _: &str,
        providers: &[&str],
        _: &[String],
    ) -> Result<Vec<Vec<flare_im_core_contracts::push_health::HealthBucket>>, TraceReadUnavailable>
    {
        Ok(vec![Vec::new(); providers.len()])
    }
}

#[async_trait::async_trait]
impl DeviceBindingRegistry for Accepting {
    async fn register(&self, _: &DevicePushToken, _: &str, _: i64) -> Result<(), BindingError> {
        Ok(())
    }
    async fn revoke(&self, _: &str) -> Result<(), BindingError> {
        Ok(())
    }
    async fn revoke_bindings(
        &self,
        _: &str,
        _: &RevocationScope,
        _: i64,
    ) -> Result<u32, BindingError> {
        Ok(0)
    }
    async fn inspect(
        &self,
        _: &str,
        _: &str,
        _: &str,
        _: &str,
        _: &str,
    ) -> Result<BindingView, BindingError> {
        Ok(BindingView {
            version: "3".into(),
            current_binding_id: "b".repeat(64),
            state: "active".into(),
        })
    }
}

fn handler(status_file: Option<PathBuf>) -> PushServiceHandler {
    let fake = Arc::new(Accepting);
    let command = PushProxyCommandHandler::new(
        fake.clone(),
        fake.clone(),
        fake.clone(),
        Arc::new(PushStatusFile::new(status_file)),
    );
    let query = PushProxyQueryHandler::new(fake.clone(), fake.clone(), fake);
    PushServiceHandler::new(Arc::new(command), Arc::new(query), None)
}

/// 经真实验签得到的用户上下文，签名应用是 `app`。
fn signed<T>(payload: T, app: &str) -> Request<T> {
    let key = SigningKey::from_bytes(&[73; 32]);
    let signer =
        SignedContextSigner::from_private_key(&key.to_pkcs8_pem(Default::default()).unwrap())
            .unwrap();
    let verifier = SignedContextVerifier::from_public_key(
        &key.verifying_key()
            .to_public_key_pem(Default::default())
            .unwrap(),
    )
    .unwrap();
    let token = signer
        .sign(&SignedContextIdentity::new(
            SignedActorType::User,
            "alice",
            app,
            "req-push",
        ))
        .unwrap();
    let mut metadata = tonic::metadata::MetadataMap::new();
    metadata.insert("x-flare-ctx", token.parse().unwrap());
    let ctx =
        flare_im_server_runtime::grpc::middleware::signed_context::verify_signed_context_metadata(
            &metadata, &verifier,
        )
        .unwrap();
    let mut request = Request::new(payload);
    request.extensions_mut().insert(ctx);
    request
}

/// 只列出 `app-b` 的 fcm。
fn status_file() -> PathBuf {
    let path = std::env::temp_dir().join(format!("flare-push-status-{}", uuid::Uuid::new_v4()));
    let document = serde_json::json!({
        "schema": "flare.mobile-push-status/v1",
        "valid_until_ms": i64::MAX,
        "applications": [{"app_id": "app-b", "providers": ["fcm"]}]
    });
    std::fs::write(&path, serde_json::to_vec(&document).unwrap()).unwrap();
    path
}

fn register_request(provider: &str) -> UserRegisterDeviceTokenRequest {
    UserRegisterDeviceTokenRequest {
        device_id: "device-1".into(),
        platform: "android".into(),
        provider: provider.into(),
        token: "t".repeat(64),
        binding_id: "b".repeat(64),
        expected_version: "absent".into(),
        expires_at_ms: i64::MAX,
        app_bundle: "com.example.chat".into(),
        ..Default::default()
    }
}

fn inspect_request(provider: &str) -> UserInspectDeviceBindingRequest {
    UserInspectDeviceBindingRequest {
        device_id: "device-1".into(),
        provider: provider.into(),
        binding_id: "b".repeat(64),
    }
}

#[tokio::test]
async fn user_routes_answer_deliverable_for_the_signed_app() {
    let path = status_file();
    let handler = handler(Some(path.clone()));
    for (app, provider, expected) in [
        ("app-b", "fcm", true),
        ("app-b", "getui", false),
        ("app-a", "fcm", false),
    ] {
        let registered = PushUserService::register_device_token(
            &handler,
            signed(register_request(provider), app),
        )
        .await
        .unwrap()
        .into_inner();
        assert!(registered.success);
        assert_eq!(registered.deliverable, Some(expected), "{app}/{provider}");
        let inspected = PushUserService::inspect_device_binding(
            &handler,
            signed(inspect_request(provider), app),
        )
        .await
        .unwrap()
        .into_inner();
        assert_eq!(inspected.state, "active");
        assert_eq!(inspected.deliverable, Some(expected), "{app}/{provider}");
    }
    std::fs::remove_file(path).unwrap();
}

#[tokio::test]
async fn without_a_status_file_user_routes_answer_false() {
    let handler = handler(None);
    let registered =
        PushUserService::register_device_token(&handler, signed(register_request("fcm"), "app-b"))
            .await
            .unwrap()
            .into_inner();
    assert_eq!(registered.deliverable, Some(false));
    let inspected =
        PushUserService::inspect_device_binding(&handler, signed(inspect_request("fcm"), "app-b"))
            .await
            .unwrap()
            .into_inner();
    assert_eq!(inspected.deliverable, Some(false));
}

#[tokio::test]
async fn the_internal_rpcs_leave_deliverable_unset() {
    let path = status_file();
    let handler = handler(Some(path.clone()));
    let registered = PushService::register_device_push_token(
        &handler,
        signed(
            RegisterDevicePushTokenRequest {
                user_id: "alice".into(),
                device_id: "device-1".into(),
                platform: "android".into(),
                provider: flare_im_core_protocol_grpc::push::DevicePushProvider::Fcm as i32,
                token: "t".repeat(64),
                binding_id: "b".repeat(64),
                expected_version: "absent".into(),
                expires_at_ms: i64::MAX,
                app_bundle: "com.example.chat".into(),
                ..Default::default()
            },
            "app-b",
        ),
    )
    .await
    .unwrap()
    .into_inner();
    assert!(registered.success);
    assert_eq!(registered.deliverable, None);
    let inspected = PushService::inspect_device_push_binding(
        &handler,
        signed(
            InspectDevicePushBindingRequest {
                user_id: "alice".into(),
                device_id: "device-1".into(),
                provider: flare_im_core_protocol_grpc::push::DevicePushProvider::Fcm as i32,
                binding_id: "b".repeat(64),
            },
            "app-b",
        ),
    )
    .await
    .unwrap()
    .into_inner();
    assert_eq!(inspected.deliverable, None);
    std::fs::remove_file(path).unwrap();
}
