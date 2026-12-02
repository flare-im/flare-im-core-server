//! 领域事件（Domain Events）
//!
//! 用于在聚合根状态发生变化时，向外部模块发布事件，实现解耦与最终一致性。

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

use crate::domain::aggregate::{
    ConnectionId, ConnectionQuality, DeviceId, DevicePriority, TokenVersion, UserId,
};

pub trait DomainEvent: Send + Sync {
    fn event_type(&self) -> &'static str;
    fn occurred_at(&self) -> DateTime<Utc>;
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectionCreatedEvent {
    pub conversation_id: ConnectionId,
    pub user_id: UserId,
    pub device_id: DeviceId,
    pub device_priority: DevicePriority,
    pub token_version: TokenVersion,
    pub occurred_at: DateTime<Utc>,
}

impl DomainEvent for ConnectionCreatedEvent {
    fn event_type(&self) -> &'static str {
        "ConnectionCreated"
    }
    fn occurred_at(&self) -> DateTime<Utc> {
        self.occurred_at
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConnectionKickedEvent {
    pub conversation_id: ConnectionId,
    pub user_id: UserId,
    pub device_id: DeviceId,
    pub reason: String,
    pub occurred_at: DateTime<Utc>,
}

impl DomainEvent for ConnectionKickedEvent {
    fn event_type(&self) -> &'static str {
        "ConnectionKicked"
    }
    fn occurred_at(&self) -> DateTime<Utc> {
        self.occurred_at
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PriorityChangedEvent {
    pub conversation_id: ConnectionId,
    pub user_id: UserId,
    pub device_id: DeviceId,
    pub old_priority: DevicePriority,
    pub new_priority: DevicePriority,
    pub occurred_at: DateTime<Utc>,
}

impl DomainEvent for PriorityChangedEvent {
    fn event_type(&self) -> &'static str {
        "PriorityChanged"
    }
    fn occurred_at(&self) -> DateTime<Utc> {
        self.occurred_at
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QualityChangedEvent {
    pub conversation_id: ConnectionId,
    pub user_id: UserId,
    pub device_id: DeviceId,
    pub old_quality: Option<ConnectionQuality>,
    pub new_quality: Option<ConnectionQuality>,
    pub occurred_at: DateTime<Utc>,
}

impl DomainEvent for QualityChangedEvent {
    fn event_type(&self) -> &'static str {
        "QualityChanged"
    }
    fn occurred_at(&self) -> DateTime<Utc> {
        self.occurred_at
    }
}
