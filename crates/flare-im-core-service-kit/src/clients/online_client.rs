use std::time::Duration;

use flare_im_server_runtime::error::Result;
use sha2::{Digest, Sha256};
use tonic::transport::Channel;

use crate::clients::{Ctx, GrpcClients};
use crate::staff_context::staff_context_request;
use flare_grpc_proto::signaling::online::online_admin_service_client::OnlineAdminServiceClient;
use flare_grpc_proto::signaling::online::online_service_client::OnlineServiceClient;
use flare_grpc_proto::signaling::online::{
    AdminGetUserPresenceRequest, AdminListUserDevicesRequest, BatchGetUserPresenceRequest,
    BatchGetUserPresenceResponse, GetDeviceRequest, GetDeviceResponse, GetUserPresenceRequest,
    GetUserPresenceResponse, KickDeviceRequest, KickDeviceResponse, KickTenantRequest,
    KickTenantResponse, ListUserDevicesRequest, ListUserDevicesResponse, LogoutRequest,
    LogoutResponse, SubscribeUserPresenceRequest,
};

const PRESENCE_WATCH_WAIT: Duration = Duration::from_secs(12);
const PRESENCE_WATCH_REQUEST_TIMEOUT: Duration = Duration::from_secs(25);

pub struct PresenceWatchSnapshot {
    pub cursor: String,
    pub presence: BatchGetUserPresenceResponse,
}

impl GrpcClients {
    pub async fn watch_user_presence(
        &self,
        ctx: &Ctx,
        token: &str,
        user_ids: Vec<String>,
        cursor: Option<&str>,
    ) -> Result<Option<PresenceWatchSnapshot>> {
        super::bounded_request(Some(PRESENCE_WATCH_REQUEST_TIMEOUT), async {
            let mut client = self
                .bounded(async { Result::Ok(self.online.lock().await.clone()) })
                .await?;
            client
                .watch_user_presence_with_ctx(ctx, token, user_ids, cursor, self.request_timeout)
                .await
        })
        .await
    }
}

/// Online 客户端。用户态方法带 Cell 签名上下文；管理员方法（`kick_*`、`admin_*`）只带
/// admin-gateway 验过后原样转发的 Staff `x-flare-ctx`（`staff_token`），租户由 Online 从令牌里取。
#[derive(Clone)]
pub struct OnlineServiceClientWrapper {
    client: OnlineServiceClient<Channel>,
    admin: OnlineAdminServiceClient<Channel>,
}

impl OnlineServiceClientWrapper {
    fn request_with_ctx<T>(ctx: &Ctx, payload: T, token: &str) -> Result<tonic::Request<T>> {
        let mut request = flare_im_server_runtime::request_with_context(payload, ctx);
        flare_im_server_runtime::set_signed_context_token(&mut request, token)?;
        Ok(request)
    }

    pub fn from_channel(channel: Channel) -> Self {
        Self {
            client: OnlineServiceClient::new(channel.clone()),
            admin: OnlineAdminServiceClient::new(channel),
        }
    }

    /// 管理员踢设备：Online 要求 `core:users:kick` 的 Staff 上下文，且设备会话属于令牌租户。
    pub async fn kick_device(
        &mut self,
        staff_token: &str,
        request: KickDeviceRequest,
    ) -> Result<KickDeviceResponse> {
        let response = self
            .client
            .kick_device(staff_context_request(request, staff_token)?)
            .await?;
        Ok(response.into_inner())
    }

    /// 管理员踢出整个租户：Online 要求 `core:tenant:kick`，请求里的 `tenant_id` 必须等于令牌租户。
    pub async fn kick_tenant(
        &mut self,
        staff_token: &str,
        request: KickTenantRequest,
    ) -> Result<KickTenantResponse> {
        let response = self
            .client
            .kick_tenant(staff_context_request(request, staff_token)?)
            .await?;
        Ok(response.into_inner())
    }

    pub async fn admin_list_user_devices(
        &mut self,
        staff_token: &str,
        request: AdminListUserDevicesRequest,
    ) -> Result<ListUserDevicesResponse> {
        let response = self
            .admin
            .admin_list_user_devices(staff_context_request(request, staff_token)?)
            .await?;
        Ok(response.into_inner())
    }

    pub async fn admin_get_user_presence(
        &mut self,
        staff_token: &str,
        request: AdminGetUserPresenceRequest,
    ) -> Result<GetUserPresenceResponse> {
        let response = self
            .admin
            .admin_get_user_presence(staff_context_request(request, staff_token)?)
            .await?;
        Ok(response.into_inner())
    }

    pub async fn get_user_presence_with_ctx(
        &mut self,
        ctx: &Ctx,
        token: &str,
        request: GetUserPresenceRequest,
    ) -> Result<GetUserPresenceResponse> {
        let response = self
            .client
            .get_user_presence(Self::request_with_ctx(ctx, request, token)?)
            .await?;
        Ok(response.into_inner())
    }

    pub async fn batch_get_user_presence_with_ctx(
        &mut self,
        ctx: &Ctx,
        token: &str,
        request: BatchGetUserPresenceRequest,
    ) -> Result<BatchGetUserPresenceResponse> {
        let response = self
            .client
            .batch_get_user_presence(Self::request_with_ctx(ctx, request, token)?)
            .await?;
        Ok(response.into_inner())
    }

    /// Opens the subscription before reading the snapshot so a change during setup
    /// either appears in that snapshot or wakes the stream.
    async fn watch_user_presence_with_ctx(
        &mut self,
        ctx: &Ctx,
        token: &str,
        user_ids: Vec<String>,
        cursor: Option<&str>,
        request_timeout: Option<Duration>,
    ) -> Result<Option<PresenceWatchSnapshot>> {
        let deadline = tokio::time::Instant::now() + PRESENCE_WATCH_WAIT;
        let request = Self::request_with_ctx(
            ctx,
            SubscribeUserPresenceRequest {
                user_ids: user_ids.clone(),
            },
            token,
        )?;
        let mut stream = super::bounded_request(
            request_timeout,
            self.client.subscribe_user_presence(request),
        )
        .await?
        .into_inner();
        let snapshot = self
            .read_watch_snapshot(ctx, token, &user_ids, request_timeout)
            .await?;
        if cursor != Some(snapshot.cursor.as_str()) {
            return Ok(Some(snapshot));
        }
        loop {
            let next = match tokio::time::timeout_at(deadline, stream.message()).await {
                Ok(next) => next?,
                Err(_) => return Ok(None),
            };
            if next.is_none() {
                return Err(tonic::Status::unavailable("presence watch ended").into());
            }
            let snapshot = self
                .read_watch_snapshot(ctx, token, &user_ids, request_timeout)
                .await?;
            if cursor != Some(snapshot.cursor.as_str()) {
                return Ok(Some(snapshot));
            }
        }
    }

    async fn read_watch_snapshot(
        &mut self,
        ctx: &Ctx,
        token: &str,
        user_ids: &[String],
        request_timeout: Option<Duration>,
    ) -> Result<PresenceWatchSnapshot> {
        let request = BatchGetUserPresenceRequest {
            user_ids: user_ids.to_vec(),
        };
        let presence = super::bounded_request(
            request_timeout,
            self.batch_get_user_presence_with_ctx(ctx, token, request),
        )
        .await?;
        let cursor = presence_cursor(user_ids, &presence);
        Ok(PresenceWatchSnapshot { cursor, presence })
    }

    pub async fn list_user_devices_with_ctx(
        &mut self,
        ctx: &Ctx,
        token: &str,
        request: ListUserDevicesRequest,
    ) -> Result<ListUserDevicesResponse> {
        let response = self
            .client
            .list_user_devices(Self::request_with_ctx(ctx, request, token)?)
            .await?;
        Ok(response.into_inner())
    }

    pub async fn get_device_with_ctx(
        &mut self,
        ctx: &Ctx,
        token: &str,
        request: GetDeviceRequest,
    ) -> Result<GetDeviceResponse> {
        let response = self
            .client
            .get_device(Self::request_with_ctx(ctx, request, token)?)
            .await?;
        Ok(response.into_inner())
    }

    pub async fn self_kick_device_with_ctx(
        &mut self,
        ctx: &Ctx,
        token: &str,
        request: KickDeviceRequest,
    ) -> Result<KickDeviceResponse> {
        let response = self
            .client
            .self_kick_device(Self::request_with_ctx(ctx, request, token)?)
            .await?;
        Ok(response.into_inner())
    }

    pub async fn logout_with_ctx(
        &mut self,
        ctx: &Ctx,
        token: &str,
        request: LogoutRequest,
    ) -> Result<LogoutResponse> {
        let response = self
            .client
            .logout(Self::request_with_ctx(ctx, request, token)?)
            .await?;
        Ok(response.into_inner())
    }
}

fn presence_cursor(users: &[String], snapshot: &BatchGetUserPresenceResponse) -> String {
    fn add_text(digest: &mut Sha256, value: &str) {
        digest.update((value.len() as u64).to_le_bytes());
        digest.update(value.as_bytes());
    }
    let mut digest = Sha256::new();
    for user in users {
        add_text(&mut digest, user);
        let Some(entry) = snapshot.presences.get(user) else {
            digest.update([0]);
            continue;
        };
        digest.update([1, u8::from(entry.is_online)]);
        if !entry.is_online {
            let seconds = entry
                .last_seen
                .as_ref()
                .map(|time| time.seconds)
                .unwrap_or(0);
            digest.update(seconds.to_le_bytes());
        }
        // Heartbeats do not change the cursor. A login or logout changes the session set.
        let mut devices: Vec<_> = entry
            .devices
            .iter()
            .map(|device| (device.device_id.as_str(), device.conversation_id.as_str()))
            .collect();
        devices.sort_unstable();
        digest.update((devices.len() as u64).to_le_bytes());
        for (device, session) in devices {
            add_text(&mut digest, device);
            add_text(&mut digest, session);
        }
    }
    hex::encode(digest.finalize())
}

#[cfg(test)]
mod tests {
    use super::*;
    use flare_grpc_proto::signaling::online::{DeviceInfo, UserPresence};

    #[test]
    fn watch_cursor_ignores_heartbeat_and_order_but_advances_for_session_changes() {
        let users = ["peer".to_string()];
        let device = |id: &str| DeviceInfo {
            device_id: id.to_owned(),
            conversation_id: id.to_owned(),
            ..Default::default()
        };
        let mut snapshot = BatchGetUserPresenceResponse {
            presences: [(
                "peer".into(),
                UserPresence {
                    user_id: "peer".into(),
                    is_online: true,
                    devices: vec![device("a"), device("b")],
                    ..Default::default()
                },
            )]
            .into(),
        };
        let original = presence_cursor(&users, &snapshot);
        let peer = snapshot.presences.get_mut("peer").unwrap();
        peer.devices.reverse();
        peer.devices[0].last_active_time = Some(Default::default());
        assert_eq!(presence_cursor(&users, &snapshot), original);
        snapshot.presences.get_mut("peer").unwrap().devices.pop();
        assert_ne!(presence_cursor(&users, &snapshot), original);
        assert_ne!(presence_cursor(&["other".into()], &snapshot), original);
    }
}
