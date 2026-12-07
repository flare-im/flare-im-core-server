//! Redis 在线状态频道的载荷编码：领域事件 → `flare_im_core_protocol_grpc` 消息（`presence_events:*`、
//! `user_presence_events:*` 发布的就是这些字节）。

use chrono::{DateTime, Utc};
use flare_im_core_protocol_grpc::signaling::online::{
    OnlineStatus, PresenceEvent, UserPresenceEvent,
};
use prost_types::Timestamp;

use crate::domain::aggregate::OnlineStatusRecord;
use crate::domain::ports::presence::{PresenceChangeEvent, UserPresenceChange};

/// 领域时刻转线上时间戳。
fn timestamp(at: DateTime<Utc>) -> Timestamp {
    Timestamp {
        seconds: at.timestamp(),
        nanos: i32::try_from(at.timestamp_subsec_nanos()).unwrap_or(i32::MAX),
    }
}

impl From<OnlineStatusRecord> for OnlineStatus {
    fn from(status: OnlineStatusRecord) -> Self {
        Self {
            online: status.online,
            server_id: status.server_id,
            cluster_id: status.cluster_id.unwrap_or_default(),
            last_seen: status.last_seen.map(timestamp),
            device_id: status.device_id.unwrap_or_default(),
            device_platform: status.device_platform.unwrap_or_default(),
            gateway_id: status.gateway_id.unwrap_or_default(),
        }
    }
}

impl From<PresenceChangeEvent> for PresenceEvent {
    fn from(event: PresenceChangeEvent) -> Self {
        Self {
            user_id: event.user_id,
            status: Some(event.status.into()),
            occurred_at: Some(timestamp(event.occurred_at)),
            conflict_action: event.conflict_action.unwrap_or(0),
            reason: event.reason.unwrap_or_default(),
        }
    }
}

impl From<UserPresenceChange> for UserPresenceEvent {
    fn from(event: UserPresenceChange) -> Self {
        Self {
            user_id: event.user_id,
            is_online: event.is_online,
            device_id: event.device_id,
            timestamp: Some(timestamp(event.occurred_at)),
        }
    }
}
