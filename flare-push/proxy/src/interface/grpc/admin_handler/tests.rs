//! 员工接口：验签与权限码、健康只读本应用、测试推送的限频、没有绑定、等不到结果与审计原因。

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Duration;

use ed25519_dalek::SigningKey;
use ed25519_dalek::pkcs8::EncodePrivateKey;
use flare_im_core_contracts::Ctx;
use flare_im_core_contracts::domain::device_handoff::DeviceHandoff;
use flare_im_core_contracts::push_health::{HealthBucket, HealthCounts};
use flare_im_core_contracts::push_trace::{PushTraceEntry, TraceStage};
use flare_im_server_runtime::auth::kid;
use flare_im_server_runtime::error::Result as FlareResult;
use flare_im_server_runtime::gateway::errors::GatewayError;
use flare_im_server_runtime::{SignedActorType, SignedContextIdentity, SignedContextSigner};
use tonic::Code;

use super::*;
use crate::domain::PushSubmission;
use crate::domain::aggregate::device_binding::BindingError;
use crate::domain::aggregate::push_trace::{PushTraceRead, TraceReadUnavailable};
use crate::domain::aggregate::test_push::{BoundDevice, TestPushError, rate_decision};
use crate::domain::ports::{
    DeviceBindingDirectory, PushEnqueuePort, PushHealthReader, PushTaskStatusPort, PushTraceReader,
    TestPushRateLimiter,
};

const APP: &str = "app-1";

/// 每个端口的替身：`app-1` 的 `u-1` 有手机和平板两条绑定；健康桶只有 `app-1` 的 fcm 有数。
#[derive(Default)]
struct Fakes {
    rate: Mutex<HashMap<String, u64>>,
    published: Mutex<Vec<(String, PushSubmission)>>,
    health_apps: Mutex<Vec<String>>,
    /// 决策链里已有的记录（按测试推送标识之外的任何键都读到它们）。
    vendor_entries: Vec<PushTraceEntry>,
}

#[async_trait::async_trait]
impl PushTaskStatusPort for Fakes {
    async fn get_task_status(&self, _: &str, _: &str) -> FlareResult<Option<String>> {
        Ok(None)
    }
}

#[async_trait::async_trait]
impl PushTraceReader for Fakes {
    async fn trace(
        &self,
        _: &str,
        _: &str,
        trace_key: &str,
    ) -> Result<Option<PushTraceRead>, TraceReadUnavailable> {
        Ok((!self.vendor_entries.is_empty()).then(|| PushTraceRead {
            trace_key: trace_key.to_string(),
            first_at_ms: 1,
            entries: self.vendor_entries.clone(),
        }))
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
impl PushHealthReader for Fakes {
    async fn buckets(
        &self,
        app_id: &str,
        providers: &[&str],
        hours: &[String],
    ) -> Result<Vec<Vec<HealthBucket>>, TraceReadUnavailable> {
        self.health_apps.lock().unwrap().push(app_id.to_string());
        Ok(providers
            .iter()
            .map(|provider| {
                hours
                    .iter()
                    .enumerate()
                    .map(|(index, _)| match (app_id, *provider, index) {
                        (APP, "fcm", 0) => HealthBucket {
                            counts: HealthCounts {
                                success: 3,
                                failure: 1,
                                dead_tokens: 1,
                            },
                            last_code: Some("UNREGISTERED".into()),
                            last_at_ms: Some(900),
                        },
                        (APP, "fcm", 5) => HealthBucket {
                            counts: HealthCounts {
                                success: 7,
                                failure: 0,
                                dead_tokens: 0,
                            },
                            ..Default::default()
                        },
                        _ => HealthBucket::default(),
                    })
                    .collect()
            })
            .collect())
    }
}

#[async_trait::async_trait]
impl PushEnqueuePort for Fakes {
    async fn publish_push(&self, ctx: &Ctx, push: &PushSubmission) -> FlareResult<()> {
        let app = ctx.app_id().unwrap_or_default().to_string();
        self.published.lock().unwrap().push((app, push.clone()));
        Ok(())
    }
    async fn publish_device_handoff(&self, _: &Ctx, _: &DeviceHandoff) -> FlareResult<()> {
        Ok(())
    }
}

#[async_trait::async_trait]
impl DeviceBindingDirectory for Fakes {
    async fn bound_devices(
        &self,
        app_id: &str,
        user_id: &str,
    ) -> Result<Vec<BoundDevice>, BindingError> {
        let device = |device_id: &str, provider: &str| BoundDevice {
            device_id: device_id.into(),
            provider: provider.into(),
        };
        Ok(match (app_id, user_id) {
            (APP, "u-1") => vec![device("phone", "fcm"), device("tablet", "apns")],
            _ => Vec::new(),
        })
    }
}

#[async_trait::async_trait]
impl TestPushRateLimiter for Fakes {
    async fn admit(&self, app_id: &str) -> Result<(), TestPushError> {
        let mut rate = self.rate.lock().unwrap();
        let count = rate.entry(app_id.to_string()).or_default();
        *count += 1;
        rate_decision(*count)
    }
}

fn handler_with(fakes: Arc<Fakes>, refusal: Option<String>) -> PushAdminHandler {
    let query = PushProxyQueryHandler::new(fakes.clone(), fakes.clone(), fakes.clone());
    let test_push = TestPushHandler::new(fakes.clone(), fakes.clone(), fakes.clone(), fakes)
        .with_wait(Duration::from_millis(60), Duration::from_millis(10));
    PushAdminHandler::new(Arc::new(query), Arc::new(test_push), refusal)
}

fn handler(fakes: Arc<Fakes>) -> PushAdminHandler {
    handler_with(fakes, None)
}

/// 经真实验签得到的员工上下文：应用 `app`、权限码 `permission`，`reason` 是审计原因。
fn staff<T>(payload: T, app: &str, permission: &str, reason: Option<&str>) -> Request<T> {
    let pem = SigningKey::from_bytes(&[61; 32])
        .to_pkcs8_pem(Default::default())
        .unwrap();
    let (signer, verifier) = SignedContextSigner::local_pair(&pem, kid::ADMIN_GATEWAY).unwrap();
    let identity = SignedContextIdentity::new(SignedActorType::Staff, "employee-1", app, "req-1")
        .with_staff_grant(Some("tenant-1".into()), Some(permission.into()), 2);
    let identity = match reason {
        Some(reason) => identity.with_reason(reason),
        None => identity,
    };
    let token = signer.sign(&identity).unwrap();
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
        .metadata_mut()
        .insert("idempotency-key", "idem-1".parse().unwrap());
    request
}

fn test_request(user_id: &str, device_id: Option<&str>) -> AdminSendTestPushRequest {
    AdminSendTestPushRequest {
        user_id: user_id.into(),
        device_id: device_id.map(str::to_string),
    }
}

fn send(app: &str, user_id: &str) -> Request<AdminSendTestPushRequest> {
    staff(
        test_request(user_id, None),
        app,
        PUSH_WRITE,
        Some("checking push"),
    )
}

fn vendor(device: &str, provider: &str, outcome: &str, code: &str) -> PushTraceEntry {
    PushTraceEntry::new(10, TraceStage::Vendor, device)
        .with("provider", provider)
        .with("outcome", outcome)
        .with("code", code)
}

#[tokio::test]
async fn without_verified_staff_every_route_is_unauthenticated() {
    let handler = handler(Arc::new(Fakes::default()));
    let trace = handler
        .admin_query_push_trace(Request::new(AdminQueryPushTraceRequest {
            user_id: "u-1".into(),
            message_id: None,
            limit: None,
        }))
        .await
        .unwrap_err();
    let health = handler
        .admin_query_push_health(Request::new(AdminQueryPushHealthRequest {}))
        .await
        .unwrap_err();
    let test = handler
        .admin_send_test_push(Request::new(test_request("u-1", None)))
        .await
        .unwrap_err();
    for status in [trace, health, test] {
        assert_eq!(status.code(), Code::Unauthenticated);
    }
}

/// 另一条路由的权限码不行：健康要 `core:push:read`，测试推送要 `core:push:write`。
#[tokio::test]
async fn another_routes_permission_is_denied() {
    let fakes = Arc::new(Fakes::default());
    let handler = handler(fakes.clone());
    let health = handler
        .admin_query_push_health(staff(AdminQueryPushHealthRequest {}, APP, USERS_READ, None))
        .await
        .unwrap_err();
    let test = handler
        .admin_send_test_push(staff(
            test_request("u-1", None),
            APP,
            PUSH_READ,
            Some("checking push"),
        ))
        .await
        .unwrap_err();
    for status in [health, test] {
        assert_eq!(status.code(), Code::PermissionDenied);
    }
    assert!(fakes.published.lock().unwrap().is_empty());
}

/// 健康只读员工上下文里的应用，按固定顺序每个厂商一行：1 小时是当前桶，24 小时是全部桶之和。
#[tokio::test]
async fn health_sums_the_staff_applications_buckets() {
    let fakes = Arc::new(Fakes::default());
    let response = handler(fakes.clone())
        .admin_query_push_health(staff(AdminQueryPushHealthRequest {}, APP, PUSH_READ, None))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(*fakes.health_apps.lock().unwrap(), vec![APP.to_string()]);
    let providers: Vec<_> = response
        .providers
        .iter()
        .map(|row| row.provider.as_str())
        .collect();
    assert_eq!(providers, vec!["apns", "fcm", "getui", "jpush"]);
    let fcm = &response.providers[1];
    let counts = |success, failure, dead_tokens| {
        Some(flare_im_core_protocol_grpc::push::PushHealthCounts {
            success,
            failure,
            dead_tokens,
        })
    };
    assert_eq!(fcm.last_hour, counts(3, 1, 1));
    assert_eq!(fcm.last_day, counts(10, 1, 1));
    assert_eq!(fcm.last_error_code, "UNREGISTERED");
    assert_eq!(fcm.last_error_at_ms, 900);
    assert_eq!(response.providers[0].last_day, counts(0, 0, 0));

    // 另一个应用的员工读到的是另一个应用的桶（这里都是空的）。
    let other = handler(fakes.clone())
        .admin_query_push_health(staff(
            AdminQueryPushHealthRequest {},
            "app-2",
            PUSH_READ,
            None,
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(
        other
            .providers
            .iter()
            .all(|row| row.last_day == counts(0, 0, 0))
    );
}

/// 测试推送入队一条 Test 提交（应用取自员工上下文，标识由幂等键算出），结果取自决策链。
#[tokio::test]
async fn a_test_push_reports_each_devices_vendor_result() {
    let fakes = Arc::new(Fakes {
        vendor_entries: vec![
            vendor("phone", "fcm", "accepted", ""),
            vendor("tablet", "apns", "invalid_token", "BadDeviceToken"),
        ],
        ..Default::default()
    });
    let response = handler(fakes.clone())
        .admin_send_test_push(send(APP, "u-1"))
        .await
        .unwrap()
        .into_inner();
    assert!(!response.pending);
    assert_eq!(response.results.len(), 2);
    assert_eq!(response.results[1].device_id, "tablet");
    assert_eq!(response.results[1].outcome, "invalid_token");
    assert_eq!(response.results[1].code, "BadDeviceToken");
    let published = fakes.published.lock().unwrap();
    assert_eq!(published.len(), 1);
    let (app, submission) = &published[0];
    assert_eq!(app, APP);
    assert_eq!(submission.kind, crate::domain::PushSubmissionKind::Test);
    assert_eq!(
        submission.task_id,
        crate::domain::aggregate::test_push::test_push_id(APP, "idem-1")
    );
}

/// 等不到厂商结果：答复 `pending`，已经入队的推送不算失败。
#[tokio::test]
async fn without_vendor_results_the_answer_is_pending() {
    let fakes = Arc::new(Fakes::default());
    let response = handler(fakes.clone())
        .admin_send_test_push(staff(
            test_request("u-1", Some("tablet")),
            APP,
            PUSH_WRITE,
            Some("checking push"),
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(response.pending);
    assert!(response.results.is_empty());
    assert_eq!(fakes.published.lock().unwrap().len(), 1);
}

/// 每个应用每分钟 6 次，第 7 次是 429 `PUSH_TEST_RATE_LIMITED`；别的应用不受影响。
#[tokio::test]
async fn the_seventh_test_push_in_a_minute_is_rate_limited() {
    let fakes = Arc::new(Fakes::default());
    let handler = handler(fakes.clone());
    for _ in 0..6 {
        handler
            .admin_send_test_push(send(APP, "u-1"))
            .await
            .unwrap();
    }
    let status = handler
        .admin_send_test_push(send(APP, "u-1"))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::ResourceExhausted);
    let translated = GatewayError::from_rpc(status);
    assert_eq!(translated.status.as_u16(), 429);
    assert_eq!(translated.reason, "PUSH_TEST_RATE_LIMITED");
    assert_eq!(fakes.published.lock().unwrap().len(), 6);
    // 别的应用另有自己的额度：限频先于绑定检查，这里走到「没有绑定」。
    let other = handler
        .admin_send_test_push(send("app-2", "u-1"))
        .await
        .unwrap_err();
    assert_eq!(other.code(), Code::NotFound);
}

/// 别的应用的用户、点名了没有绑定的设备：404 `PUSH_TEST_NO_BINDING`，什么都不入队。
#[tokio::test]
async fn a_user_without_bindings_here_is_not_found() {
    let fakes = Arc::new(Fakes::default());
    let handler = handler(fakes.clone());
    for request in [
        send(APP, "u-other"),
        send("app-2", "u-1"),
        staff(
            test_request("u-1", Some("laptop")),
            APP,
            PUSH_WRITE,
            Some("checking push"),
        ),
    ] {
        let status = handler.admin_send_test_push(request).await.unwrap_err();
        assert_eq!(status.code(), Code::NotFound);
        assert_eq!(
            GatewayError::from_rpc(status).reason,
            "PUSH_TEST_NO_BINDING"
        );
    }
    assert!(fakes.published.lock().unwrap().is_empty());
}

/// 没有审计原因、没有幂等键、或推送入队被拒（broker 来源没落实）时都不发。
#[tokio::test]
async fn a_test_push_needs_a_reason_a_key_and_an_open_broker() {
    let fakes = Arc::new(Fakes::default());
    let status = handler(fakes.clone())
        .admin_send_test_push(staff(test_request("u-1", None), APP, PUSH_WRITE, None))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::PermissionDenied);

    let mut no_key = send(APP, "u-1");
    no_key.metadata_mut().remove("idempotency-key");
    let status = handler(fakes.clone())
        .admin_send_test_push(no_key)
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument);

    let status = handler_with(fakes.clone(), Some("provenance not enforced".into()))
        .admin_send_test_push(send(APP, "u-1"))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::Unavailable);
    assert!(fakes.published.lock().unwrap().is_empty());
}
