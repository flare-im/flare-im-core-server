use std::collections::HashMap;

use flare_im_server_runtime::error::Result;
use serde::Deserialize;

use crate::domain::aggregate::Connection;
use crate::domain::aggregate::OnlineStatusRecord;
use crate::domain::aggregate::{
    ConnectionId, DeviceAppState, DeviceConflictStrategy, DeviceId, DeviceStateUpdate, UserId,
};

pub mod staff_kick;

/// A physical gateway connection removed by an atomic login admission.
/// The gateway must close only this connection, never a newer reconnect on
/// the same device ID.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct EvictedConnection {
    pub conversation_id: String,
    pub device_id: String,
    pub connection_id: String,
    /// 为什么被挤掉，决定下发给旧连接的踢线原因（[`EvictionCause::kick_reason`]）。
    #[serde(default)]
    pub cause: EvictionCause,
}

/// 登录准入挤掉一条旧连接的原因（准入脚本按记录给出）。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EvictionCause {
    /// 同一设备 ID 的新连接接替了旧连接。
    #[default]
    Replaced,
    /// 冲突策略挤掉了同一用户的另一台设备：互斥策略下的任何其他设备，或平台互斥策略下同平台的
    /// 其他设备。
    DeviceConflict,
    /// 设备数超过上限，挤掉了最早登录的设备。
    DeviceCap,
}

impl EvictionCause {
    /// 下发给被挤掉的连接的踢线原因。设备冲突是 [`kick_reason::DEVICE_CONFLICT`]：客户端据此结束
    /// 会话、不再自动重连（否则它连回去又把新设备挤掉，两台设备来回互踢）；同设备接替与超出设备数
    /// 上限仍是 [`kick_reason::SESSION_REPLACED`]。
    pub fn kick_reason(self) -> &'static str {
        match self {
            Self::DeviceConflict => kick_reason::DEVICE_CONFLICT,
            Self::Replaced | Self::DeviceCap => kick_reason::SESSION_REPLACED,
        }
    }
}

pub trait ConversationRepository: Send + Sync {
    async fn plan_staff_kick(
        &self,
        _command: &staff_kick::StaffKick<'_>,
    ) -> Result<staff_kick::KickPlan> {
        Err(flare_im_server_runtime::flare_err!(
            flare_im_server_runtime::error::ErrorCode::ServiceUnavailable,
            "operator command store unavailable"
        ))
    }

    async fn confirm_staff_kick(&self, _command_id: &str) -> Result<bool> {
        Err(flare_im_server_runtime::flare_err!(
            flare_im_server_runtime::error::ErrorCode::ServiceUnavailable,
            "operator command store unavailable"
        ))
    }

    async fn save_connection(&self, connection: &Connection) -> Result<()>;
    async fn admit_connection(
        &self,
        connection: &Connection,
        gateway_connection_id: &str,
        strategy: DeviceConflictStrategy,
        max_devices: u32,
    ) -> Result<Vec<EvictedConnection>>;
    async fn remove_connection(
        &self,
        app_id: &str,
        conversation_id: &ConnectionId,
        user_id: &UserId,
    ) -> Result<()>;

    /// Publish a physical-session-only kick, then atomically remove that session.
    /// Failed publication leaves it retryable; replacement/index must survive.
    /// Return the old physical gateway ID. Unsupported adapters fail closed.
    /// A kick that is durably recorded but not yet confirmed by its gateway fails with
    /// [`KICK_PENDING_CONFIRMATION`] (see [`is_kick_pending_confirmation`]).
    async fn remove_connection_for_kick(
        &self,
        _app: &str,
        _session: &ConnectionId,
        _user: &UserId,
        _reason: &str,
    ) -> Result<Option<String>> {
        Err(flare_im_server_runtime::flare_err!(
            flare_im_server_runtime::error::ErrorCode::ServiceUnavailable,
            "conditional session removal unavailable"
        ))
    }
    /// Persist exact revoked authentication sessions before enumerating/kicking connections.
    /// Admission and tombstones share the same storage serialization boundary.
    #[allow(clippy::too_many_arguments)]
    async fn revoke_identity_sessions(
        &self,
        _app: &str,
        _user: &UserId,
        _session_ids: &[String],
        _cutoff_ms: i64,
        _request_id: &str,
        _actor_id: &str,
        _signing_key_id: &str,
    ) -> Result<u32> {
        Err(flare_im_server_runtime::flare_err!(
            flare_im_server_runtime::error::ErrorCode::ServiceUnavailable,
            "identity session revocation unavailable"
        ))
    }

    async fn touch_connection(
        &self,
        app_id: &str,
        conversation_id: &ConnectionId,
        user_id: &UserId,
    ) -> Result<()>;

    /// 记录一条会话的设备状态上报：应用状态、注意力、角标在一次读改写里原子更新，并发的心跳
    /// 或踢线不会被它覆盖，也不会把已移除的会话写回来。「进入当前应用状态的时刻」只在应用状态
    /// 变化时前移，取存储侧的时钟；心跳时间与 TTL 不动。会话已不存在返回 `false`。
    /// 不支持的适配器按不可用处理。
    async fn report_device_state(
        &self,
        _app_id: &str,
        _conversation_id: &ConnectionId,
        _user_id: &UserId,
        _update: DeviceStateUpdate,
    ) -> Result<bool> {
        Err(flare_im_server_runtime::flare_err!(
            flare_im_server_runtime::error::ErrorCode::ServiceUnavailable,
            "device state store unavailable"
        ))
    }

    async fn fetch_statuses(
        &self,
        app_id: &str,
        user_ids: &[String],
    ) -> Result<HashMap<String, OnlineStatusRecord>>;
    async fn get_user_connections(&self, app_id: &str, user_id: &UserId)
    -> Result<Vec<Connection>>;
    async fn remove_user_connections(
        &self,
        app_id: &str,
        user_id: &UserId,
        device_ids: Option<&[DeviceId]>,
    ) -> Result<()>;
    async fn get_connection_by_device(
        &self,
        app_id: &str,
        user_id: &UserId,
        device_id: &DeviceId,
    ) -> Result<Option<Connection>>;

    async fn list_user_connections(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
    ) -> Result<Vec<Connection>>;

    /// 分页读取应用在线索引 `app:sessions:{app}`（v2 长度编码成员）。
    /// 返回 `(next_cursor, members)`；`next_cursor == 0` 表示扫完。
    async fn scan_app_sessions(
        &self,
        app_id: &str,
        cursor: u64,
        count: usize,
    ) -> Result<(u64, Vec<String>)>;

    /// 从应用在线索引移除一个成员（会话已不存在的陈旧项）。
    async fn unindex_app_session(&self, app_id: &str, member: &str) -> Result<()>;

    /// 通知各网关关闭该用户的全部长连接（撤销即断的 kick 频道）。`reason` 是网关关连接前
    /// 下发给客户端的类型化原因（KICKED 帧），见 [`kick_reason`]。
    async fn broadcast_user_kick(
        &self,
        app_id: &str,
        user_id: &str,
        device_id: Option<&str>,
        connection_id: Option<&str>,
        reason: &str,
    ) -> Result<()>;

    /// 告诉各网关这个用户此刻在用（前台且 `ATTENTIVE`）的设备，网关再告诉这个用户在本节点的
    /// 每条连接有没有别的设备在用。尽力而为；不支持的适配器什么都不发（多端策略在链路上不生效）。
    async fn broadcast_device_attention(
        &self,
        _app_id: &str,
        _user_id: &str,
        _attentive_devices: &[String],
    ) -> Result<()> {
        Ok(())
    }
}

/// 网关连接索引里一条会话当前的归属（读自 `session:{app}:{user}` 的那个字段），连同清扫器把
/// 它交接给推送通道时要用的设备与应用状态。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionOwner {
    pub gateway_id: String,
    /// 会话登记时刻（毫秒）。
    pub created_at_ms: i64,
    /// 会话所属设备。
    pub device_id: String,
    /// 设备最近一次上报的应用状态。提示本来就归推送通道的设备（已托管，或在后台不能自己提示）
    /// 不用补提示，清扫时不交接。
    pub app_state: DeviceAppState,
}

/// 网关宕机清扫所需的存储操作：单例锁、已知网关与租约、网关连接索引
/// （约定见 `flare_im_core_service_kit::gateway::lease`）。
pub trait GatewaySweepRepository: Send + Sync {
    /// 抢占或续期清扫器单例锁（`SET NX PX` + 持有者续期）；返回本实例是否持有。
    async fn hold_sweeper_lock(&self, token: &str, ttl: std::time::Duration) -> Result<bool>;
    /// 释放自己持有的锁（停机时），别人的锁不动。
    async fn release_sweeper_lock(&self, token: &str) -> Result<()>;
    /// `gw:known` 里的全部网关（含重启遗留的孤儿网关）。
    async fn known_gateways(&self) -> Result<Vec<String>>;
    /// 逐个网关的租约是否存在，顺序与入参一致。
    async fn leases_present(&self, gateway_ids: &[String]) -> Result<Vec<bool>>;
    /// 分批读取网关连接索引：`(next_cursor, members)`，`next_cursor == 0` 表示读完。
    async fn scan_gateway_connections(
        &self,
        gateway_id: &str,
        cursor: u64,
        count: usize,
    ) -> Result<(u64, Vec<String>)>;
    /// 成员指向的会话现在归谁；会话已不存在返回 `None`。
    async fn session_owner(
        &self,
        app_id: &str,
        user_id: &str,
        session_field: &str,
    ) -> Result<Option<SessionOwner>>;
    /// 从网关连接索引里去掉一个已无对应会话（或无法解析）的成员。
    async fn forget_gateway_connection(&self, gateway_id: &str, member: &str) -> Result<()>;
    /// 租约仍缺失时删除网关连接索引并移出 `gw:known`（同一脚本内判定）；网关已带着同一 ID
    /// 回来时不动，返回 `false`。
    async fn retire_gateway(&self, gateway_id: &str) -> Result<bool>;
}

/// `app:sessions:{app}` 的 v2 成员编码：`v2:{user-byte-length}:{user}:{device}`。
/// User/device IDs may contain `:`, so splitting on the first delimiter is unsafe.
pub fn app_session_member_prefix(user_id: &str) -> String {
    format!("v2:{}:{user_id}:", user_id.len())
}

pub fn app_session_member(user_id: &str, device_id: &str) -> String {
    format!("{}{device_id}", app_session_member_prefix(user_id))
}

/// 反解 v2 成员；不双读旧的歧义格式。
pub fn parse_app_session_member(member: &str) -> Option<(&str, &str)> {
    let rest = member.strip_prefix("v2:")?;
    let (length, rest) = rest.split_once(':')?;
    let user_len = length.parse::<usize>().ok()?;
    let user = rest.get(..user_len)?;
    let device = rest.get(user_len..)?.strip_prefix(':')?;
    (!user.is_empty() && !device.is_empty()).then_some((user, device))
}

/// 订阅仓库接口
pub trait SubscriptionRepository: Send + Sync {
    /// 添加订阅
    async fn add_subscription(&self, app_id: &str, user_id: String, topic: String) -> Result<()>;
    async fn remove_subscription(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
        topics: &[String],
    ) -> Result<()>;
    async fn get_user_subscriptions(
        &self,
        ctx: &flare_im_server_runtime::context::Context,
    ) -> Result<Vec<(String, HashMap<String, String>)>>;
    /// 获取主题的所有订阅者
    async fn get_topic_subscribers(&self, app_id: &str, topic: &str) -> Result<Vec<String>>;
}

/// 踢线已经持久登记、目标网关还没确认关闭连接时，[`ConversationRepository::remove_connection_for_kick`]
/// 返回的错误原因（错误码 `ServiceUnavailable`）。
pub const KICK_PENDING_CONFIRMATION: &str = "kick command pending receiver confirmation";

/// 这次踢线是不是「已登记、待网关确认」。登记是持久的，后台会一直推进到网关确认、会话移除为止：
/// 调用方这一次拿到的是错误，但这条会话必然会结束，而它结束时不再经过调用方。
pub fn is_kick_pending_confirmation(error: &flare_im_server_runtime::error::FlareError) -> bool {
    error.code() == Some(flare_im_server_runtime::error::ErrorCode::ServiceUnavailable)
        && error.reason() == KICK_PENDING_CONFIRMATION
}

/// 踢线时下发给客户端的类型化原因（KICKED 帧的 message）。
pub mod kick_reason {
    /// 应用停用 / 删除中：与建连拒绝、HTTP 拒绝用同一个错误码。
    pub const APP_UNAVAILABLE: &str = "APP_UNAVAILABLE";
    /// 运维按设备踢下线。
    pub const DEVICE_KICKED: &str = "DEVICE_KICKED";
    /// 同一用户的另一台设备登录，冲突策略（互斥，或平台互斥下的同平台）把这台设备挤下线
    /// （「已在别处登录」）。与 flare-im-transport `common::kick::DEVICE_CONFLICT_REASON` 是同一个值：
    /// 客户端收到后结束会话、不再自动重连。
    pub const DEVICE_CONFLICT: &str = "DEVICE_CONFLICT";
    /// 同设备的新连接接替了旧连接，或设备数超限挤掉了旧设备。
    pub const SESSION_REPLACED: &str = "SESSION_REPLACED";
}

#[cfg(test)]
mod tests {
    use super::*;

    /// 冲突策略挤掉的其他设备下发 DEVICE_CONFLICT（客户端结束会话、不再重连）；同设备接替与超出
    /// 设备数上限仍是 SESSION_REPLACED。
    #[test]
    fn only_device_conflict_evictions_end_the_kicked_session() {
        assert_eq!(
            EvictionCause::DeviceConflict.kick_reason(),
            kick_reason::DEVICE_CONFLICT
        );
        assert_eq!(
            EvictionCause::Replaced.kick_reason(),
            kick_reason::SESSION_REPLACED
        );
        assert_eq!(
            EvictionCause::DeviceCap.kick_reason(),
            kick_reason::SESSION_REPLACED
        );
    }

    /// 准入脚本的输出：每条带 `cause`；没带的按同设备接替处理。
    #[test]
    fn admission_results_carry_the_eviction_cause() {
        let evicted: Vec<EvictedConnection> = serde_json::from_str(
            r#"[
              {"conversation_id":"c1","device_id":"d1","connection_id":"p1","cause":"device_conflict"},
              {"conversation_id":"c2","device_id":"d2","connection_id":"p2","cause":"replaced"},
              {"conversation_id":"c3","device_id":"d3","connection_id":"p3","cause":"device_cap"},
              {"conversation_id":"c4","device_id":"d4","connection_id":"p4"}
            ]"#,
        )
        .unwrap();
        let causes: Vec<EvictionCause> = evicted.iter().map(|e| e.cause).collect();
        assert_eq!(
            causes,
            vec![
                EvictionCause::DeviceConflict,
                EvictionCause::Replaced,
                EvictionCause::DeviceCap,
                EvictionCause::Replaced,
            ]
        );
    }
}
