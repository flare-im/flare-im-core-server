//! 别的设备在不在用：订阅 Redis `{namespace}:attention`（与 kick 频道同一个 namespace），把 Online
//! 发布的「这个用户此刻在用的设备」（`flare_im_core_service_kit::device_attention`）告诉这个用户在
//! 本节点的每条连接：各自有没有别的设备在用，以 `DEVICE_STATE_ACK`（state 未指定）下发。
//!
//! 尽力而为：写不出去的连接等这个用户下一次上报或登出时再收到。信号只按用户查本节点的连接，
//! 一个信号的代价是这个用户在本节点的连接数。

use std::sync::Arc;
use std::time::Duration;

use flare_im_core_contracts::domain::app::is_valid_app_id;
use flare_im_core_protocol::common::{DeviceAppState, DeviceStateAck};
use flare_im_core_service_kit::device_attention::{
    DeviceAttention, MAX_DEVICE_ATTENTION_BYTES, attention_channel,
};
use flare_im_transport::protocol::{
    Frame, Reliability, device_state_ack, frame_with_system_command,
};
use flare_im_transport::server::DeviceOwner;
use flare_im_transport::server::connection::ConnectionRegistryPort;
use futures::StreamExt;
use prost::Message as _;
use tracing::{debug, info, warn};

/// 启动后台订阅任务（尽力而为，断线 3 s 后重连）。
pub fn spawn_attention_subscriber(
    redis_url: String,
    namespace: String,
    connection_manager: Arc<dyn ConnectionRegistryPort>,
) {
    let channel = attention_channel(&namespace);
    tokio::spawn(async move {
        loop {
            if let Err(err) =
                run_subscriber(&redis_url, &channel, connection_manager.as_ref()).await
            {
                warn!(%err, channel = %channel, "attention subscriber error; reconnecting in 3s");
            }
            tokio::time::sleep(Duration::from_secs(3)).await;
        }
    });
    info!("device attention subscriber spawned");
}

async fn run_subscriber(
    redis_url: &str,
    channel: &str,
    connection_manager: &dyn ConnectionRegistryPort,
) -> flare_im_server_runtime::error::Result<()> {
    let client = redis::Client::open(redis_url)?;
    let mut pubsub = client.get_async_pubsub().await?;
    pubsub.subscribe(channel).await?;
    info!(channel = %channel, "subscribed to device attention channel");
    let mut stream = pubsub.on_message();
    while let Some(msg) = stream.next().await {
        let Some(signal) = msg
            .get_payload::<String>()
            .ok()
            .and_then(|payload| parse_signal(&payload))
        else {
            warn!("malformed device attention signal ignored");
            continue;
        };
        // 一个用户在一个节点上只有几条连接，就地写完，不另起任务。
        forward(connection_manager, &signal).await;
    }
    Ok(())
}

/// 应用是规范化的应用 ID、用户非空的信号。
fn parse_signal(payload: &str) -> Option<DeviceAttention> {
    if payload.len() > MAX_DEVICE_ATTENTION_BYTES {
        return None;
    }
    let signal: DeviceAttention = serde_json::from_str(payload).ok()?;
    (is_valid_app_id(&signal.app_id)
        && flare_im_core_contracts::app::normalize_app_id(&signal.app_id) == signal.app_id
        && !signal.user_id.trim().is_empty())
    .then_some(signal)
}

/// 给本节点这个用户的已认证连接各写一帧；返回写出的条数。
async fn forward(
    connection_manager: &dyn ConnectionRegistryPort,
    signal: &DeviceAttention,
) -> usize {
    let owner = DeviceOwner::new(Some(signal.app_id.as_str()), signal.user_id.as_str());
    let mut written = 0;
    for connection_id in connection_manager.get_user_connections(&owner).await {
        let Some((_, info)) = connection_manager.get_connection(&connection_id).await else {
            continue;
        };
        if !info.authenticated
            || info.user_id.as_deref() != Some(signal.user_id.as_str())
            || info.metadata.get("app_id") != Some(&signal.app_id)
        {
            continue;
        }
        let device_id = info
            .device_info
            .as_ref()
            .map(|device| device.device_id.as_str())
            .unwrap_or_default();
        let frame = attention_frame(signal.others_attentive(device_id));
        match connection_manager
            .send_frame_to(&connection_id, &frame, None)
            .await
        {
            Ok(()) => written += 1,
            Err(error) => debug!(%connection_id, %error, "device attention write failed"),
        }
    }
    written
}

/// 不应答任何上报的 `DEVICE_STATE_ACK`：state 未指定，只带别的设备在不在用。
fn attention_frame(others_attentive: bool) -> Frame {
    let ack = DeviceStateAck {
        state: DeviceAppState::Unspecified as i32,
        server_time: chrono::Utc::now().timestamp_millis(),
        other_device_attentive: others_attentive,
    };
    frame_with_system_command(
        device_state_ack(ack.encode_to_vec()),
        Reliability::BestEffort,
    )
}

#[cfg(test)]
#[path = "attention_subscriber_redis_tests.rs"]
mod tests;
