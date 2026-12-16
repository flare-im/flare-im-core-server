//! Push Proxy `PushService` 的 gRPC 适配器，Online 的两个出站端口都落在它上面：
//! [`DeviceHandoffReporter`] → `ReportDeviceHandoff`（网关失联交接），
//! [`PushBindingRevoker`] → `RevokeDeviceBindings`（服务端有意结束会话时按范围吊销推送绑定）。
//!
//! 每次调用带一枚本 Cell 现签的 Service 上下文：主体是 Online 自己，应用是这次调用所属的应用。
//! Push Proxy 对这两个 RPC 只收内部工作负载的已验证身份，并把调用限定在签名应用内。
//! 静态地址的通道取自 service-kit 的通道缓存（建连有上限、HTTP/2 探活），两个端口共用；调用遇到
//! 传输层失败时丢弃，下一次调用重新解析、新建连接。

use flare_im_core_contracts::service_names::SIGNALING_ONLINE;
use flare_im_core_protocol_grpc::push::push_service_client::PushServiceClient;
use flare_im_core_protocol_grpc::push::revoke_device_bindings_request::{
    App as AppScope, Device as DeviceScope, IdentitySessions as IdentitySessionsScope, Scope,
    User as UserScope,
};
use flare_im_core_protocol_grpc::push::{ReportDeviceHandoffRequest, RevokeDeviceBindingsRequest};
use std::sync::Arc;

use flare_im_core_protocol::common::{DeviceHandoff, DeviceHandoffCause};
use flare_im_core_service_kit::discovery::{DISCOVERY_ROUTE_PREFIX, GrpcChannelResolver};
use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, FlareError, Result};
use flare_im_server_runtime::{
    SignedActorType, SignedContextIdentity, SignedContextSigner, set_signed_context_token,
};
use tonic::transport::Channel;

use crate::domain::ports::device_handoff::{DeviceHandoffReporter, GatewayLostHandoff};
use crate::domain::ports::push_binding::{
    BindingRevocation, BindingRevocationScope, PushBindingRevoker,
};

/// 签名上下文里的凭据标识：与接入网关的 `signaling-gateway` 同一套命名，Push Proxy 可据此区分
/// 调用来自哪类工作负载。
pub const PUSH_PROXY_CREDENTIAL_ID: &str = "signaling-online";

pub struct GrpcPushProxyClient {
    /// Push Proxy `PushService` 的地址：`http(s)://` 静态地址或 `discovery://<服务名>`。
    authority: String,
    /// 本 Cell 的签名器（`FLARE_CORE_INTERNAL_CTX_PRIVATE_KEY`）。
    signer: SignedContextSigner,
    /// 进程级 gRPC 通道解析器（静态通道缓存与 `discovery://` 发现）。
    channels: Arc<GrpcChannelResolver>,
}

impl GrpcPushProxyClient {
    /// 通道惰性建立：Push Proxy 暂不可达时 Online 照常启动，调用按次失败。地址写错则在启动时
    /// 报出来，而不是等到第一次要用的时候。
    pub fn new(
        authority: &str,
        signer: SignedContextSigner,
        channels: Arc<GrpcChannelResolver>,
    ) -> Result<Self> {
        let authority = authority.trim();
        let addressed = ["http://", "https://", DISCOVERY_ROUTE_PREFIX]
            .into_iter()
            .any(|scheme| {
                authority
                    .strip_prefix(scheme)
                    .is_some_and(|target| !target.is_empty())
            });
        if !addressed || authority.chars().any(char::is_whitespace) {
            return Err(ErrorBuilder::new(
                ErrorCode::ConfigurationError,
                "push proxy address must be an http://, https:// or discovery:// gRPC address",
            )
            .build_error());
        }
        Ok(Self {
            authority: authority.to_string(),
            signer,
            channels,
        })
    }

    /// Online 自己的 Service 上下文，限定在这次调用所属的应用。签不出来时重试也一样：不可重试。
    fn context_token(&self, app_id: &str, request_id: &str) -> Result<String> {
        self.signer
            .sign(
                &SignedContextIdentity::new(
                    SignedActorType::Service,
                    SIGNALING_ONLINE,
                    app_id,
                    request_id,
                )
                .with_credential_id(PUSH_PROXY_CREDENTIAL_ID),
            )
            .map_err(|error| final_failure("push proxy context could not be signed", error))
    }

    /// 带签名上下文的请求。
    fn signed_request<T>(
        &self,
        app_id: &str,
        request_id: &str,
        payload: T,
    ) -> Result<tonic::Request<T>> {
        let token = self.context_token(app_id, request_id)?;
        let mut request = tonic::Request::new(payload);
        set_signed_context_token(&mut request, &token)
            .map_err(|status| final_failure("push proxy context could not be attached", status))?;
        Ok(request)
    }

    async fn channel(&self) -> Result<Channel> {
        self.channels
            .resolve(&self.authority)
            .await
            .map_err(|error| unavailable("push proxy channel unavailable", error))
    }

    /// 调用失败：传输层出的错就丢弃缓存的通道，下一次调用重建。
    fn call_failed(&self, reason: &str, status: tonic::Status) -> FlareError {
        self.channels
            .invalidate_static_channel_on_transport_failure(&self.authority, &status);
        unavailable(reason, status)
    }

    /// 交接调用失败：推送代理明确拒绝（身份或载荷不被接受）时重试结果一样，不可重试；其余按
    /// 暂时性故障处理。
    fn handoff_failed(&self, status: tonic::Status) -> FlareError {
        match status.code() {
            tonic::Code::PermissionDenied
            | tonic::Code::Unauthenticated
            | tonic::Code::InvalidArgument
            | tonic::Code::FailedPrecondition
            | tonic::Code::Unimplemented => {
                final_failure("push proxy refused the device handoff", status)
            }
            _ => self.call_failed("device handoff report failed", status),
        }
    }
}

/// 线上的交接记录。Online 只报网关失联：`pending` 为空，补提示范围由 `since` 起的变更决定；
/// `connection_id` 是被清扫的会话 ID。
fn device_handoff(handoff: &GatewayLostHandoff) -> DeviceHandoff {
    DeviceHandoff {
        app_id: handoff.app_id.clone(),
        user_id: handoff.user_id.clone(),
        device_id: handoff.device_id.clone(),
        connection_id: handoff.session_id.clone(),
        gateway_id: handoff.gateway_id.clone(),
        cause: DeviceHandoffCause::GatewayLost as i32,
        since: handoff.since_ms,
        occurred_at: handoff.occurred_at_ms,
        pending: Vec::new(),
    }
}

/// 线上的吊销请求：范围一一对应。点名一台设备的请求设备 ID 不能为空，点名身份会话的请求会话不能
/// 为空：宁可报错，也不能把吊销放大。`registered_before` 原样取请求提交时定下的时刻，重试不会改它；
/// 没有这个时刻的请求不发：不带上限的吊销会清掉设备重新登录后登记的绑定。
fn revocation_request(revocation: &BindingRevocation) -> Result<RevokeDeviceBindingsRequest> {
    let invalid =
        |reason: &str| Err(ErrorBuilder::new(ErrorCode::InvalidParameter, reason).build_error());
    if revocation.registered_before_ms <= 0 {
        return invalid("a binding revocation needs the time of the event that triggered it");
    }
    let scope = match &revocation.scope {
        BindingRevocationScope::Device { device_id, .. } if device_id.trim().is_empty() => {
            return invalid("a device binding revocation needs a device id");
        }
        BindingRevocationScope::Device { user_id, device_id } => Scope::Device(DeviceScope {
            user_id: user_id.clone(),
            device_id: device_id.clone(),
        }),
        BindingRevocationScope::User { user_id } => Scope::User(UserScope {
            user_id: user_id.clone(),
        }),
        BindingRevocationScope::App => Scope::App(AppScope {}),
        BindingRevocationScope::IdentitySessions { session_ids, .. } if session_ids.is_empty() => {
            return invalid("an identity session binding revocation needs a session id");
        }
        BindingRevocationScope::IdentitySessions {
            user_id,
            session_ids,
        } => Scope::IdentitySessions(IdentitySessionsScope {
            user_id: user_id.clone(),
            session_ids: session_ids.clone(),
        }),
    };
    Ok(RevokeDeviceBindingsRequest {
        app_id: revocation.app_id.clone(),
        reason: revocation.reason.as_str().to_string(),
        registered_before: revocation.registered_before_ms,
        scope: Some(scope),
    })
}

fn unavailable(reason: &str, error: impl std::fmt::Display) -> FlareError {
    ErrorBuilder::new(ErrorCode::ServiceUnavailable, reason)
        .details(error.to_string())
        .build_error()
}

/// 重试结果也一样的失败：不可重试。
fn final_failure(reason: &str, error: impl std::fmt::Display) -> FlareError {
    ErrorBuilder::new(ErrorCode::OperationFailed, reason)
        .details(error.to_string())
        .build_error()
}

impl DeviceHandoffReporter for GrpcPushProxyClient {
    async fn report(&self, handoff: &GatewayLostHandoff, request_id: &str) -> Result<()> {
        let request = self.signed_request(
            &handoff.app_id,
            request_id,
            ReportDeviceHandoffRequest {
                handoff: Some(device_handoff(handoff)),
            },
        )?;
        let channel = self.channel().await?;
        match PushServiceClient::new(channel)
            .report_device_handoff(request)
            .await
        {
            Ok(response) if response.get_ref().accepted => Ok(()),
            Ok(_) => Err(ErrorBuilder::new(
                ErrorCode::OperationFailed,
                "push proxy did not accept the device handoff",
            )
            .build_error()),
            Err(status) => Err(self.handoff_failed(status)),
        }
    }
}

impl PushBindingRevoker for GrpcPushProxyClient {
    async fn revoke(&self, revocation: &BindingRevocation) -> Result<u32> {
        let request = self.signed_request(
            &revocation.app_id,
            &uuid::Uuid::new_v4().to_string(),
            revocation_request(revocation)?,
        )?;
        let channel = self.channel().await?;
        match PushServiceClient::new(channel)
            .revoke_device_bindings(request)
            .await
        {
            Ok(response) => Ok(response.get_ref().revoked),
            Err(status) => Err(self.call_failed("push binding revocation failed", status)),
        }
    }
}

#[cfg(test)]
mod tests {
    use ed25519_dalek::SigningKey;
    use ed25519_dalek::pkcs8::{EncodePrivateKey, EncodePublicKey};
    use flare_im_server_runtime::SignedContextVerifier;

    use super::*;
    use crate::domain::ports::push_binding::BindingRevocationReason;

    fn keys() -> (SignedContextSigner, SignedContextVerifier) {
        let key = SigningKey::from_bytes(&[41; 32]);
        (
            SignedContextSigner::from_private_key(&key.to_pkcs8_pem(Default::default()).unwrap())
                .unwrap(),
            SignedContextVerifier::from_public_key(
                &key.verifying_key()
                    .to_public_key_pem(Default::default())
                    .unwrap(),
            )
            .unwrap(),
        )
    }

    fn handoff() -> GatewayLostHandoff {
        GatewayLostHandoff {
            app_id: "app-a".to_string(),
            user_id: "alice".to_string(),
            device_id: "phone".to_string(),
            session_id: "7c0a3f0e-5b1d-4a55-9c57-2f1f6f3f8a10".to_string(),
            gateway_id: "gw-1".to_string(),
            since_ms: 1_700_000_000_000,
            occurred_at_ms: 1_700_000_030_000,
        }
    }

    /// 没有进程在听的地址。
    fn unreachable_authority() -> String {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        format!("http://{}", listener.local_addr().unwrap())
    }

    /// 线上记录：原因是网关失联，`connection_id` 是会话 ID，`pending` 为空。
    #[test]
    fn a_gateway_lost_handoff_maps_onto_the_wire_record() {
        let wire = device_handoff(&handoff());
        assert_eq!(wire.app_id, "app-a");
        assert_eq!(wire.user_id, "alice");
        assert_eq!(wire.device_id, "phone");
        assert_eq!(wire.connection_id, "7c0a3f0e-5b1d-4a55-9c57-2f1f6f3f8a10");
        assert_eq!(wire.gateway_id, "gw-1");
        assert_eq!(wire.cause(), DeviceHandoffCause::GatewayLost);
        assert_eq!(wire.since, 1_700_000_000_000);
        assert_eq!(wire.occurred_at, 1_700_000_030_000);
        assert!(wire.pending.is_empty());
    }

    /// 触发吊销的事件发生的时刻（用例里的固定值）。
    const DECIDED_AT_MS: i64 = 1_700_000_040_000;

    /// 吊销请求：四种范围一一映射到线上的范围；原因是约定的小写名；`registered_before` 是请求里
    /// 定下的时刻。
    #[test]
    fn a_binding_revocation_maps_onto_the_wire_request() {
        let one = revocation_request(&BindingRevocation::device(
            "app-a",
            "alice",
            "phone",
            BindingRevocationReason::DeviceReplaced,
            DECIDED_AT_MS,
        ))
        .unwrap();
        assert_eq!(one.app_id, "app-a");
        assert_eq!(
            one.scope,
            Some(Scope::Device(DeviceScope {
                user_id: "alice".into(),
                device_id: "phone".into()
            }))
        );
        assert_eq!(one.reason, "device_replaced");
        assert_eq!(one.registered_before, DECIDED_AT_MS);

        let all = revocation_request(&BindingRevocation::user(
            "app-a",
            "alice",
            BindingRevocationReason::Kicked,
            DECIDED_AT_MS + 1,
        ))
        .unwrap();
        assert_eq!(
            all.scope,
            Some(Scope::User(UserScope {
                user_id: "alice".into()
            }))
        );
        assert_eq!(all.reason, "kicked");
        assert_eq!(all.registered_before, DECIDED_AT_MS + 1);

        let app = revocation_request(&BindingRevocation::new(
            "app-a",
            BindingRevocationScope::App,
            BindingRevocationReason::AppKicked,
            DECIDED_AT_MS,
        ))
        .unwrap();
        assert_eq!(app.scope, Some(Scope::App(AppScope {})));
        assert_eq!(app.reason, "app_kicked");

        let sessions = vec!["7c0a3f0e-5b1d-4a55-9c57-2f1f6f3f8a10".to_string()];
        let identity = revocation_request(&BindingRevocation::new(
            "app-a",
            BindingRevocationScope::IdentitySessions {
                user_id: "alice".into(),
                session_ids: sessions.clone(),
            },
            BindingRevocationReason::IdentityRevoked,
            DECIDED_AT_MS,
        ))
        .unwrap();
        assert_eq!(
            identity.scope,
            Some(Scope::IdentitySessions(IdentitySessionsScope {
                user_id: "alice".into(),
                session_ids: sessions
            }))
        );
        assert_eq!(identity.reason, "identity_revoked");
    }

    /// 点名一台设备却没有设备 ID、点名身份会话却没有会话：报错，不会放大成用户的全部设备。
    #[test]
    fn a_named_revocation_without_its_target_is_never_widened() {
        for device_id in ["", "  "] {
            let error = revocation_request(&BindingRevocation::device(
                "app-a",
                "alice",
                device_id,
                BindingRevocationReason::Kicked,
                DECIDED_AT_MS,
            ))
            .err()
            .unwrap_or_else(|| panic!("{device_id:?} must be rejected"));
            assert_eq!(error.code(), Some(ErrorCode::InvalidParameter));
        }
        let error = revocation_request(&BindingRevocation::new(
            "app-a",
            BindingRevocationScope::IdentitySessions {
                user_id: "alice".into(),
                session_ids: Vec::new(),
            },
            BindingRevocationReason::IdentityRevoked,
            DECIDED_AT_MS,
        ))
        .unwrap_err();
        assert_eq!(error.code(), Some(ErrorCode::InvalidParameter));
    }

    /// 没有事件时刻的吊销不发：不带上限会清掉设备重新登录后登记的绑定。
    #[test]
    fn a_revocation_without_the_event_time_is_not_sent() {
        for registered_before_ms in [0, -1] {
            let error = revocation_request(&BindingRevocation::device(
                "app-a",
                "alice",
                "phone",
                BindingRevocationReason::Kicked,
                registered_before_ms,
            ))
            .err()
            .unwrap_or_else(|| panic!("{registered_before_ms} must be rejected"));
            assert_eq!(error.code(), Some(ErrorCode::InvalidParameter));
        }
    }

    /// 调用带的是 Online 自己的 Service 身份，应用取自这次调用；每次现签，请求 ID 由调用方给
    /// （同一次交接的重试共用一个）。
    #[test]
    fn calls_are_signed_as_the_online_service_within_the_app() {
        let (signer, verifier) = keys();
        let client =
            GrpcPushProxyClient::new("http://127.0.0.1:50091", signer, Default::default()).unwrap();

        let first = verifier
            .verify(&client.context_token("app-a", "req-1").unwrap())
            .unwrap();
        assert_eq!(first.actor_type, SignedActorType::Service);
        assert_eq!(first.actor_id, SIGNALING_ONLINE);
        assert_eq!(first.actor_id, "flare-signaling-online");
        assert_eq!(first.app_id, "app-a");
        assert_eq!(
            first.credential_id.as_deref(),
            Some(PUSH_PROXY_CREDENTIAL_ID)
        );

        let second = verifier
            .verify(&client.context_token("app-b", "req-1").unwrap())
            .unwrap();
        assert_eq!(second.app_id, "app-b");
        assert_eq!(
            (first.request_id.as_str(), second.request_id.as_str()),
            ("req-1", "req-1")
        );
        // 应用为空签不出上下文：不会带着无应用的身份去调用，重试也一样。
        let error = client.context_token("", "req-1").unwrap_err();
        assert!(!error.is_retryable());
    }

    /// 推送代理明确拒绝的交接重试结果一样，不可重试；其余失败按暂时性故障可重试。
    #[test]
    fn only_explicit_handoff_refusals_are_final() {
        let client =
            GrpcPushProxyClient::new("http://127.0.0.1:50091", keys().0, Default::default())
                .unwrap();
        for status in [
            tonic::Status::permission_denied("caller not permitted"),
            tonic::Status::unauthenticated("signed identity required"),
            tonic::Status::invalid_argument("handoff required"),
            tonic::Status::failed_precondition("app mismatch"),
            tonic::Status::unimplemented("no such rpc"),
        ] {
            assert!(
                !client.handoff_failed(status.clone()).is_retryable(),
                "{status}"
            );
        }
        for status in [
            tonic::Status::unavailable("connection refused"),
            tonic::Status::deadline_exceeded("timeout"),
            tonic::Status::internal("broker publish failed"),
        ] {
            assert!(
                client.handoff_failed(status.clone()).is_retryable(),
                "{status}"
            );
        }
    }

    /// 地址只收 `http(s)://` 与 `discovery://`，写错在构造时报出来。
    #[test]
    fn the_push_proxy_address_is_checked_up_front() {
        for accepted in [
            "http://127.0.0.1:50091",
            "https://push-proxy.internal:443",
            " http://push-proxy:50091 ",
            "discovery://flare-push-proxy",
        ] {
            assert!(
                GrpcPushProxyClient::new(accepted, keys().0, Default::default()).is_ok(),
                "{accepted}"
            );
        }
        for rejected in [
            "",
            "push-proxy:50091",
            "http://",
            "discovery://",
            "http://push proxy:50091",
            "nats://push-proxy:4222",
        ] {
            let error = GrpcPushProxyClient::new(rejected, keys().0, Default::default())
                .err()
                .unwrap_or_else(|| panic!("{rejected:?} must be rejected"));
            assert_eq!(error.code(), Some(ErrorCode::ConfigurationError));
        }
    }

    /// Push Proxy 不可达：两个端口的调用都按次失败，不 panic、不挂住。
    #[tokio::test]
    async fn an_unreachable_push_proxy_fails_the_call() {
        let client =
            GrpcPushProxyClient::new(&unreachable_authority(), keys().0, Default::default())
                .unwrap();
        let limit = std::time::Duration::from_secs(10);

        let error = tokio::time::timeout(limit, client.report(&handoff(), "req-1"))
            .await
            .expect("a refused connection fails without waiting")
            .expect_err("nothing answers on that port");
        assert_eq!(error.code(), Some(ErrorCode::ServiceUnavailable));
        assert!(
            error.is_retryable(),
            "an unreachable proxy is worth retrying"
        );

        let revocation = BindingRevocation::device(
            "app-a",
            "alice",
            "phone",
            BindingRevocationReason::Kicked,
            DECIDED_AT_MS,
        );
        let error = tokio::time::timeout(limit, client.revoke(&revocation))
            .await
            .expect("a refused connection fails without waiting")
            .expect_err("nothing answers on that port");
        assert_eq!(error.code(), Some(ErrorCode::ServiceUnavailable));
    }
}
