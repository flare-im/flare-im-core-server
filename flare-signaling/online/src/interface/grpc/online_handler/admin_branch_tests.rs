//! 管理员分支：缺上下文、错误 kid、平台断言、权限码不符、跨应用的负向用例，外加应用只取自
//! 签名的正向对照；`KickApp` 另有调度器断言分支。

use std::collections::HashMap;
use std::sync::Mutex;

use ed25519_dalek::SigningKey;
use ed25519_dalek::pkcs8::{EncodePrivateKey, EncodePublicKey};
use flare_im_core_service_kit::control_auth::{
    CORE_PROJECTION_AUDIENCE, PLATFORM_ISSUER, PROJECTION_WORKER_SUBJECT, SCHEDULER_SUBJECT,
};
use flare_im_server_runtime::auth::{KeySet, kid};
use flare_im_server_runtime::context::Context;
use flare_im_server_runtime::error::Result as FlareResult;
use flare_im_server_runtime::{SignedContextIdentity, SignedContextSigner};
use flare_proto::common::{DeviceAppState as ProtoAppState, DeviceAttention as ProtoAttention};
use tokio::sync::mpsc;
use tonic::Code;

use super::*;

mod admin_reads_tests;
mod binding_revocation_tests;
mod device_state_tests;
mod kicks_tests;

/// 测试部署信任的业务集成服务身份。
const INTEGRATION: &str = "business-integration";
use crate::application::handlers::command::{
    OnlineStatusService, SubscriptionService, UserService,
};
use crate::domain::aggregate::OnlineStatusRecord;
use crate::domain::aggregate::{Connection, ConnectionCreateParams};
use crate::domain::aggregate::{
    ConnectionId, DeviceAppState, DeviceAttention, DeviceId, DevicePriority, DeviceStateUpdate,
    TokenVersion, UserId,
};
use crate::domain::ports::connection_event_publisher::NoopConnectionEventPublisher;
use crate::domain::ports::presence::PresenceChangeEvent;
use crate::domain::ports::push_binding::{
    BindingRevocation, BindingRevocationReason, BindingRevocationSink,
};
use crate::domain::write_repo::EvictedConnection;

/// 按 (app, user) 分桶的会话存储；实现管理员分支与设备状态上报会走到的读写。
#[derive(Default)]
struct AppSessions {
    sessions: Mutex<HashMap<(String, String), Vec<Connection>>>,
    kicked: Mutex<Vec<(String, String)>>,
}

impl AppSessions {
    fn seed(&self, app: &str, user: &str, device: &str) {
        let connection = Connection::create(ConnectionCreateParams {
            user_id: UserId::new(user.to_string()).unwrap(),
            device_id: DeviceId::new(device.to_string()).unwrap(),
            app_id: app.to_string(),
            device_platform: "ios".to_string(),
            server_id: "s".to_string(),
            gateway_id: "g".to_string(),
            device_priority: DevicePriority::Normal,
            token_version: TokenVersion::from(0),
            initial_quality: None,
            app_state: DeviceAppState::Active,
            attention: DeviceAttention::Unspecified,
        });
        self.sessions
            .lock()
            .unwrap()
            .entry((app.to_string(), user.to_string()))
            .or_default()
            .push(connection);
    }

    fn devices(&self, app: &str, user: &str) -> Vec<String> {
        self.sessions
            .lock()
            .unwrap()
            .get(&(app.to_string(), user.to_string()))
            .map(|list| {
                list.iter()
                    .map(|c| c.device_id().as_str().to_string())
                    .collect()
            })
            .unwrap_or_default()
    }
}

impl ConversationRepository for AppSessions {
    async fn save_connection(&self, _: &Connection) -> FlareResult<()> {
        unreachable!("admin branch never saves connections")
    }
    async fn admit_connection(
        &self,
        connection: &Connection,
        _: &str,
        _: crate::domain::aggregate::DeviceConflictStrategy,
        _: u32,
    ) -> FlareResult<Vec<EvictedConnection>> {
        self.sessions
            .lock()
            .unwrap()
            .entry((
                connection.app_id().to_string(),
                connection.user_id().as_str().to_string(),
            ))
            .or_default()
            .push(connection.clone());
        Ok(Vec::new())
    }
    async fn report_device_state(
        &self,
        app_id: &str,
        connection_id: &ConnectionId,
        user_id: &UserId,
        update: DeviceStateUpdate,
    ) -> FlareResult<bool> {
        let mut sessions = self.sessions.lock().unwrap();
        let Some(connection) = sessions
            .get_mut(&(app_id.to_string(), user_id.as_str().to_string()))
            .and_then(|list| list.iter_mut().find(|c| c.id() == connection_id))
        else {
            return Ok(false);
        };
        connection.report_device_state(update, chrono::Utc::now());
        Ok(true)
    }
    async fn remove_connection(
        &self,
        app_id: &str,
        connection_id: &ConnectionId,
        user_id: &UserId,
    ) -> FlareResult<()> {
        if let Some(list) = self
            .sessions
            .lock()
            .unwrap()
            .get_mut(&(app_id.to_string(), user_id.as_str().to_string()))
        {
            list.retain(|c| c.id() != connection_id);
        }
        Ok(())
    }
    async fn revoke_identity_sessions(
        &self,
        app: &str,
        user: &UserId,
        _: &[String],
        _: i64,
        _: &str,
        _: &str,
        _: &str,
    ) -> FlareResult<u32> {
        self.kicked
            .lock()
            .unwrap()
            .push((app.to_owned(), user.as_str().to_owned()));
        Ok(1)
    }
    async fn touch_connection(&self, _: &str, _: &ConnectionId, _: &UserId) -> FlareResult<()> {
        Ok(())
    }

    async fn remove_connection_for_kick(
        &self,
        app: &str,
        id: &ConnectionId,
        user: &UserId,
        reason: &str,
    ) -> FlareResult<Option<String>> {
        let session = self
            .get_user_connections(app, user)
            .await?
            .into_iter()
            .find(|s| s.id() == id);
        let Some(session) = session else {
            return Ok(None);
        };
        self.broadcast_user_kick(
            app,
            user.as_str(),
            Some(session.device_id().as_str()),
            Some(&format!("physical-{}", id.as_str())),
            reason,
        )
        .await?;
        self.remove_connection(app, id, user).await?;
        Ok(Some(format!("physical-{}", id.as_str())))
    }
    async fn fetch_statuses(
        &self,
        _: &str,
        _: &[String],
    ) -> FlareResult<HashMap<String, OnlineStatusRecord>> {
        Ok(HashMap::new())
    }
    async fn get_user_connections(
        &self,
        app_id: &str,
        user_id: &UserId,
    ) -> FlareResult<Vec<Connection>> {
        Ok(self
            .sessions
            .lock()
            .unwrap()
            .get(&(app_id.to_string(), user_id.as_str().to_string()))
            .cloned()
            .unwrap_or_default())
    }
    async fn remove_user_connections(
        &self,
        _: &str,
        _: &UserId,
        _: Option<&[DeviceId]>,
    ) -> FlareResult<()> {
        Ok(())
    }
    async fn get_connection_by_device(
        &self,
        app_id: &str,
        user_id: &UserId,
        device_id: &DeviceId,
    ) -> FlareResult<Option<Connection>> {
        Ok(self
            .get_user_connections(app_id, user_id)
            .await?
            .into_iter()
            .find(|c| c.device_id() == device_id))
    }
    async fn list_user_connections(&self, _: &Context) -> FlareResult<Vec<Connection>> {
        Ok(Vec::new())
    }
    async fn scan_app_sessions(
        &self,
        app_id: &str,
        _: u64,
        _: usize,
    ) -> FlareResult<(u64, Vec<String>)> {
        let members = self
            .sessions
            .lock()
            .unwrap()
            .iter()
            .filter(|((app, _), _)| app == app_id)
            .flat_map(|((_, user), list)| {
                list.iter()
                    .map(|c| {
                        crate::domain::write_repo::app_session_member(
                            user,
                            c.device_id().as_str(),
                        )
                    })
                    .collect::<Vec<_>>()
            })
            .collect();
        Ok((0, members))
    }
    async fn unindex_app_session(&self, _: &str, _: &str) -> FlareResult<()> {
        Ok(())
    }
    async fn broadcast_user_kick(
        &self,
        app_id: &str,
        user_id: &str,
        _: Option<&str>,
        _: Option<&str>,
        _: &str,
    ) -> FlareResult<()> {
        self.kicked
            .lock()
            .unwrap()
            .push((app_id.to_string(), user_id.to_string()));
        Ok(())
    }
}

struct NoSubscriptions;

impl SubscriptionRepository for NoSubscriptions {
    async fn add_subscription(&self, _: &str, _: String, _: String) -> FlareResult<()> {
        Ok(())
    }
    async fn remove_subscription(&self, _: &Context, _: &[String]) -> FlareResult<()> {
        Ok(())
    }
    async fn get_user_subscriptions(
        &self,
        _: &Context,
    ) -> FlareResult<Vec<(String, HashMap<String, String>)>> {
        Ok(Vec::new())
    }
    async fn get_topic_subscribers(&self, _: &str, _: &str) -> FlareResult<Vec<String>> {
        Ok(Vec::new())
    }
}

struct NoPresence;

impl PresencePublisher for NoPresence {
    async fn publish_presence_event(&self, _: &str, _: PresenceChangeEvent) -> FlareResult<()> {
        Ok(())
    }
    async fn publish_user_presence_event(
        &self,
        _: &str,
        _: crate::domain::ports::presence::UserPresenceChange,
    ) -> FlareResult<()> {
        Ok(())
    }
}

struct NoWatcher;

impl PresenceWatcher for NoWatcher {
    async fn watch_presence(
        &self,
        _: &str,
        _: &[String],
    ) -> FlareResult<mpsc::Receiver<FlareResult<PresenceChangeEvent>>> {
        Ok(mpsc::channel(1).1)
    }
}

type Handler = OnlineHandler<AppSessions, NoSubscriptions, NoPresence, NoWatcher>;

/// 平台钥（调度器断言）、网关钥与 hook 钥（Staff 上下文）。
const PLATFORM_KEY: [u8; 32] = [37; 32];
const GATEWAY_KEY: [u8; 32] = [38; 32];
const HOOK_KEY: [u8; 32] = [39; 32];

fn pem(seed: [u8; 32]) -> (String, String) {
    let key = SigningKey::from_bytes(&seed);
    (
        key.to_pkcs8_pem(Default::default()).unwrap().to_string(),
        key.verifying_key()
            .to_public_key_pem(Default::default())
            .unwrap(),
    )
}

fn handler(repo: Arc<AppSessions>, with_key: bool) -> Handler {
    handler_revoking(repo, with_key, None)
}

/// 同 [`handler`]，领域服务接上推送绑定吊销的出口。
fn handler_revoking(
    repo: Arc<AppSessions>,
    with_key: bool,
    revocations: Option<Arc<dyn BindingRevocationSink>>,
) -> Handler {
    let control =
        with_key.then(|| PlatformAssertionVerifier::from_public_key(&pem(PLATFORM_KEY).1).unwrap());
    let staff = with_key.then(|| {
        let mut keys = KeySet::empty();
        keys.insert(kid::GATEWAY, &pem(GATEWAY_KEY).1).unwrap();
        keys.insert(kid::HOOK, &pem(HOOK_KEY).1).unwrap();
        SignedContextVerifier::from_key_set(keys).require_staff_kid([kid::GATEWAY])
    });
    OnlineHandler::new(
        Arc::new(OnlineCommandHandler::new(
            Arc::new(
                OnlineStatusService::<_, NoopConnectionEventPublisher>::new(
                    repo.clone(),
                    "gw".to_string(),
                )
                .with_binding_revocations(revocations.clone()),
            ),
            Arc::new(SubscriptionService::new(
                Arc::new(NoSubscriptions),
                Arc::new(NoPresence),
            )),
        )),
        Arc::new(OnlineQueryHandler::new(repo.clone())),
        Arc::new(OnlineUserHandler::new(Arc::new(
            UserService::new(repo).with_binding_revocations(revocations),
        ))),
        Arc::new(OnlinePresenceWatcherHandler::new(Arc::new(NoWatcher))),
    )
    .with_control_verifier(control)
    .with_staff_verifier(staff)
    .with_trusted_integrations(TrustedIntegrationPrincipals::parse(INTEGRATION))
}

fn seeded() -> Arc<AppSessions> {
    let repo = Arc::new(AppSessions::default());
    repo.seed("app-a", "u1", "a1");
    repo.seed("app-b", "u1", "b1");
    repo.seed("app-b", "u1", "b2");
    repo.seed("app-b", "u9", "b9");
    repo
}

/// 平台签的控制断言，放在 `authorization`。
fn signed<T>(payload: T, subject: &str, app: &str, token_use: &str, aud: &str) -> Request<T> {
    let token = flare_im_server_runtime::TokenService::from_ed25519_private_key(
        &pem(PLATFORM_KEY).0,
        PLATFORM_ISSUER,
        60,
    )
    .unwrap()
    .generate_with_ed25519(subject, Some(app), token_use, aud)
    .unwrap();
    let mut request = Request::new(payload);
    request
        .metadata_mut()
        .insert("authorization", format!("Bearer {token}").parse().unwrap());
    request
}

fn staff_token(seed: [u8; 32], key_id: &str, app: &str, permission: &str) -> String {
    SignedContextSigner::from_private_key(&pem(seed).0)
        .unwrap()
        .with_kid(key_id)
        .unwrap()
        .sign(
            &SignedContextIdentity::new(SignedActorType::Staff, "employee-1", app, "req-1")
                .with_staff_grant(Some("org-1".into()), Some(permission.into()), 2),
        )
        .unwrap()
}

fn with_ctx<T>(payload: T, token: &str) -> Request<T> {
    let mut request = Request::new(payload);
    request
        .metadata_mut()
        .insert("x-flare-ctx", token.parse().unwrap());
    request
}

/// 网关 admin 分区签的 Staff 上下文，带 `permission`。
fn staff<T>(payload: T, app: &str, permission: &str) -> Request<T> {
    with_ctx(
        payload,
        &staff_token(GATEWAY_KEY, kid::GATEWAY, app, permission),
    )
}

fn admin<T>(payload: T, app: &str) -> Request<T> {
    staff(payload, app, USERS_READ)
}

fn devices_req(user: &str) -> AdminListUserDevicesRequest {
    AdminListUserDevicesRequest {
        user_id: user.to_string(),
    }
}

fn presence_req(user: &str) -> AdminGetUserPresenceRequest {
    AdminGetUserPresenceRequest {
        user_id: user.to_string(),
    }
}

fn device_ids(response: ListUserDevicesResponse) -> Vec<String> {
    let mut ids: Vec<_> = response.devices.into_iter().map(|d| d.device_id).collect();
    ids.sort();
    ids
}
