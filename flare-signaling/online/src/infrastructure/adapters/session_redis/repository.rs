use std::collections::HashMap;
use std::sync::Arc;

use chrono::{DateTime, TimeZone, Utc};
use flare_im_core_service_kit::redis_connection::{RedisConnectionLimits, SharedRedisConnection};
use flare_im_server_runtime::auth::KickSignal;
use flare_im_server_runtime::error::Result;
use redis::{AsyncCommands, aio::ConnectionManager};
use serde::{Deserialize, Serialize};

use super::RedisSessionSettings;
use crate::domain::aggregate::Connection;
use crate::domain::aggregate::OnlineStatusRecord;
use crate::domain::aggregate::{
    ConnectionId, DeviceAppState, DeviceAttention, DeviceConflictStrategy, DeviceId,
    DevicePriority, DeviceStateUpdate, TokenVersion, UserId,
};
use crate::domain::ports::presence::{PresenceChangeEvent, UserPresenceChange};
use crate::domain::write_repo::{
    ConversationRepository, EvictedConnection, KICK_PENDING_CONFIRMATION, app_session_member,
    app_session_member_prefix,
};
use flare_im_server_runtime::context::Context as SrvContext;

const CONNECTION_KEY_PREFIX: &str = "session";

/// 准入脚本 `ARGV[4]` 认的冲突策略编码（1 互斥、2 平台互斥、3 共存）。
fn admission_strategy_code(strategy: DeviceConflictStrategy) -> i32 {
    match strategy {
        DeviceConflictStrategy::Exclusive => 1,
        DeviceConflictStrategy::PlatformExclusive => 2,
        DeviceConflictStrategy::Coexist => 3,
    }
}
/// 应用在线索引：`app:sessions:{app}` = SET of v2 长度编码成员，TTL 与 `session:{app}:{user}` 同步续期。
const APP_SESSIONS_KEY_PREFIX: &str = "app:sessions";

// Both the user hash and the app device index are changed by one Redis
// script. A competing login cannot observe a partial eviction/admission or
// let two devices exceed the cap. The script returns only old physical
// connection IDs, each with why it was evicted (`replaced`: same device ID,
// `device_conflict`: another device removed by the Exclusive /
// PlatformExclusive rule, `device_cap`: over the device cap), which selects
// the kick reason; publishing the resulting kick is deliberately outside the
// session Redis transaction because the kick store may be a separate Redis.
//
// 同一个脚本里维护网关连接索引 `gw:conns:{gateway_id}`（新连接 SADD、被挤掉的 SREM），网关宕机后
// 清扫器据此找到它的全部会话。Dragonfly 默认不许脚本访问未声明的键：KEYS[3] 是新连接所在网关的
// 集合，KEYS[4..] 是调用方预先声明的其他网关集合；要挤掉的记录落在未声明的网关上时，脚本在任何
// 写入之前返回 `{"retry_with":[...]}`，调用方带上这些键重试。
//
// KEYS: 1 会话哈希，2 应用索引，3.. 网关连接集合
// ARGV: 1 会话字段，2 记录，3 TTL，4 冲突策略，5 设备上限，6 应用索引成员前缀，7 用户 ID，
//       8 网关连接集合键前缀
const ADMIT_CONNECTION_SCRIPT: &str = r#"
local function gateway_member(app, field)
  return 'v1:' .. string.len(app) .. ':' .. app .. ':' .. string.len(ARGV[7]) .. ':' .. ARGV[7] .. ':' .. field
end
local new = cjson.decode(ARGV[2])
if type(new.identity_session_id) == 'string' and new.identity_session_id ~= ''
    and redis.call('SISMEMBER', KEYS[4], new.identity_session_id) == 1 then
  return redis.error_reply('TOKEN_REVOKED')
end
local current = redis.call('HGETALL', KEYS[1])
local records = {}
local devices = {}
for i = 1, #current, 2 do
  local ok, rec = pcall(cjson.decode, current[i + 1])
  if not ok or type(rec) ~= 'table' or rec.app_id ~= new.app_id
      or type(rec.connection_id) ~= 'string' or rec.connection_id == ''
      or type(rec.device_id) ~= 'string' or rec.device_id == '' then
    return redis.error_reply('invalid existing app session')
  end
  if rec.connection_id == new.connection_id then
    return redis.error_reply('physical connection already admitted')
  end
  table.insert(records, { field = current[i], value = rec })
  local entry = devices[rec.device_id]
  if not entry then
    entry = { created_at = tonumber(rec.created_at) or tonumber(rec.last_seen) or 0 }
    devices[rec.device_id] = entry
  elseif (tonumber(rec.created_at) or 0) < entry.created_at then
    entry.created_at = tonumber(rec.created_at) or 0
  end
end

local strategy = tonumber(ARGV[4])
local removed_devices = {}
for _, item in ipairs(records) do
  local rec = item.value
  if rec.device_id == new.device_id then
    removed_devices[rec.device_id] = 'replaced'
  elseif strategy == 1
      or (strategy == 2 and rec.device_platform == new.device_platform) then
    removed_devices[rec.device_id] = 'device_conflict'
  end
end

local cap = tonumber(ARGV[5]) or 0
if cap > 0 then
  local remaining = 0
  for device, _ in pairs(devices) do
    if not removed_devices[device] then remaining = remaining + 1 end
  end
  while remaining >= cap do
    local oldest_device = nil
    local oldest_at = nil
    for device, entry in pairs(devices) do
      if not removed_devices[device] and
          (oldest_at == nil or entry.created_at < oldest_at or
          (entry.created_at == oldest_at and device < oldest_device)) then
        oldest_device = device
        oldest_at = entry.created_at
      end
    end
    if not oldest_device then break end
    removed_devices[oldest_device] = 'device_cap'
    remaining = remaining - 1
  end
end

local declared = {}
for i = 3, #KEYS do declared[KEYS[i]] = true end
local undeclared = {}
for _, item in ipairs(records) do
  local rec = item.value
  local gateway = tostring(rec.gateway_id or '')
  if removed_devices[rec.device_id] and not declared[ARGV[8] .. gateway] then
    table.insert(undeclared, gateway)
  end
end
if #undeclared > 0 then return cjson.encode({ retry_with = undeclared }) end

local evicted = {}
for _, item in ipairs(records) do
  local rec = item.value
  if removed_devices[rec.device_id] then
    redis.call('HDEL', KEYS[1], item.field)
    redis.call('SREM', ARGV[8] .. tostring(rec.gateway_id or ''), gateway_member(rec.app_id, item.field))
    table.insert(evicted, { conversation_id = rec.conversation_id, device_id = rec.device_id, connection_id = rec.connection_id, cause = removed_devices[rec.device_id] })
  end
end
for device, _ in pairs(removed_devices) do
  redis.call('SREM', KEYS[2], ARGV[6] .. device)
end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
redis.call('EXPIRE', KEYS[1], ARGV[3])
redis.call('SADD', KEYS[2], ARGV[6] .. new.device_id)
redis.call('EXPIRE', KEYS[2], ARGV[3])
redis.call('SADD', KEYS[3], gateway_member(new.app_id, ARGV[1]))
if #evicted == 0 then return '[]' end
return cjson.encode(evicted)
"#;

#[derive(Debug, Clone, Serialize, Deserialize)]
struct RedisConnectionRecord {
    conversation_id: String,
    gateway_id: String,
    server_id: String,
    device_id: String,
    device_platform: String,
    connection_id: String,
    created_at: i64,
    last_seen: i64,
    device_priority: i32,
    token_version: i64,
    app_id: String,
    #[serde(default)]
    identity_session_id: Option<String>,
    /// 设备应用状态：`active` / `standby` / `parking` / `deferred`，缺失即 `active`。推送路由直接
    /// 读这几个字段判断设备的提示归链路上的进程还是推送通道，字段名与取值是两边共用的格式。
    #[serde(default)]
    app_state: DeviceAppState,
    /// 用户注意力：`unspecified` / `attentive` / `idle`，缺失即 `unspecified`。
    #[serde(default)]
    attention: DeviceAttention,
    /// 最近一次应用状态变化的时刻（Unix 毫秒），缺失即 0。
    #[serde(default)]
    state_since_ms: i64,
    /// 最近一次上报的未读总数，缺失即 0。
    #[serde(default)]
    badge: u32,
}

// 设备状态上报：对会话哈希里的那个字段做一次读改写。与心跳、踢线同在脚本里串行，上报不会把
// 已经移除的会话写回来，也不会盖掉并发心跳写入的 `last_seen`。只改设备状态这四个字段：不续 TTL、
// 不动 `last_seen`，上报不算心跳。`state_since_ms` 只在应用状态真的变了才前移，取 Redis 自己的
// 时钟：多个 Online 实例与网关的本地时钟不参与，同一条记录上的先后只有一个基准。
//
// 记下时返回这条会话的设备标识（调用方据此写推送闸门的设备信号），会话已不存在时返回空。
//
// KEYS: 1 会话哈希
// ARGV: 1 会话字段，2 应用，3 应用状态，4 注意力，5 角标
const REPORT_DEVICE_STATE_SCRIPT: &str = r#"
local raw = redis.call('HGET', KEYS[1], ARGV[1])
if not raw then return false end
local rec = cjson.decode(raw)
if rec.app_id ~= ARGV[2] then return redis.error_reply('session app mismatch') end
if (rec.app_state or 'active') ~= ARGV[3] then
  local time = redis.call('TIME')
  rec.state_since_ms = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
end
rec.app_state = ARGV[3]
rec.attention = ARGV[4]
rec.badge = tonumber(ARGV[5])
redis.call('HSET', KEYS[1], ARGV[1], cjson.encode(rec))
return tostring(rec.device_id)
"#;

// 推送闸门读的两种设备信号，写在会话记录所在的 Redis 里，Push Server 按同样的键读（见
// `flare-push/server` 的 `RedisDeviceSignals`），键名与取值格式是两边共用的存储格式：
//
// - `push:dev:active:{app}:{user}:{device}`：设备最近一次以前台状态登录或上报的时刻（毫秒）。
//   闸门在下一次碰到这台设备时发现它比自己记下的新，就把这台设备的通知槽位整体作废、退出摘要模式。
// - `push:dev:badge:{app}:{user}:{device}`：`{未读总数}:{时刻}`，设备最近一次上报非前台状态时
//   带的角标基线。闸门发现它比自己采用的新，就以它为基线重新累加。
//
// 时刻取 Redis 的时钟，与会话记录的 `state_since_ms` 同一个基准。
const PUSH_DEVICE_ACTIVE_KEY_PREFIX: &str = "push:dev:active";
const PUSH_DEVICE_BADGE_KEY_PREFIX: &str = "push:dev:badge";
/// 设备信号保留多久。比闸门里任何状态都活得长：闸门的设备状态一天不写就过期。
const PUSH_DEVICE_SIGNAL_TTL_MS: u64 = 2 * 24 * 60 * 60 * 1000;

// KEYS: 1 信号键
// ARGV: 1 取值前缀（角标基线为 `{未读总数}:`，前台标记为空），2 保留毫秒
const MARK_PUSH_DEVICE_SIGNAL_SCRIPT: &str = r#"
local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)
redis.call('SET', KEYS[1], ARGV[1] .. string.format('%d', now), 'PX', ARGV[2])
return 1
"#;

/// 推送闸门要知道的一次设备状态变化。
enum PushDeviceSignal {
    /// 设备以前台状态登录或上报。
    Active,
    /// 设备上报了非前台状态，带当时的未读总数。
    BadgeBase(u32),
}

fn push_device_signal_key(prefix: &str, app_id: &str, user_id: &str, device_id: &str) -> String {
    format!("{prefix}:{app_id}:{user_id}:{device_id}")
}

#[derive(Clone)]
pub struct RedisConversationRepository {
    commands: Option<Arc<sqlx::PgPool>>,
    /// 会话所在实例的连接：构造时定下，第一次用时建立，之后各调用复用（不再每次新建）。
    redis: Arc<SharedRedisConnection>,
    /// kick 频道所在实例（token_store profile），与 signaling-gateway 的订阅端一致；
    /// 与会话同一实例时就是 `redis`。
    kick_redis: Arc<SharedRedisConnection>,
    settings: RedisSessionSettings,
}

/// 一个 Redis 实例的进程内共享连接，用默认的建连与应答上限。
fn shared_connection(client: redis::Client) -> Arc<SharedRedisConnection> {
    Arc::new(SharedRedisConnection::new(
        client,
        RedisConnectionLimits::default(),
    ))
}

// No split HGET/HDEL/unindex window: a concurrent login may replace the same device.
// Return the removed record's PHYSICAL connection, not a user/device-wide broadcast.
// KEYS[3]/ARGV[5]（可选）：该记录所在网关的连接集合与成员，随会话一起移除。调用方按 ARGV[4]
// 的物理连接读出的记录给出网关；ARGV[4] 不符时脚本不删，集合也不动，两边仍一致。
const REMOVE_FOR_KICK: &str = r#"
local raw = redis.call('HGET', KEYS[1], ARGV[1])
if not raw then return false end
local rec = cjson.decode(raw)
if rec.app_id ~= ARGV[2] or type(rec.connection_id) ~= 'string' or rec.connection_id == '' then
  return redis.error_reply('invalid kick session')
end
if ARGV[4] and rec.connection_id ~= ARGV[4] then return false end
local keep = false
for _, value in ipairs(redis.call('HVALS', KEYS[1])) do
  local other = cjson.decode(value)
  if other.conversation_id ~= rec.conversation_id and other.device_id == rec.device_id then keep = true end
end
redis.call('HDEL', KEYS[1], ARGV[1])
if not keep then redis.call('SREM', KEYS[2], ARGV[3] .. rec.device_id) end
if KEYS[3] and ARGV[5] then redis.call('SREM', KEYS[3], ARGV[5]) end
return rec.connection_id
"#;

/// 准入脚本要挤掉的记录落在未声明的网关上时，带上这些网关重试的次数上限。一次重试就能补齐
/// 读到的全部网关；只有并发登录不断把记录换到新网关上时才会用尽。
const ADMIT_ATTEMPTS: usize = 3;

/// 准入脚本的应答：挤掉的连接，或要求带上更多网关连接集合重试。
#[derive(Deserialize)]
#[serde(untagged)]
enum AdmissionReply {
    RetryWith { retry_with: Vec<String> },
    Evicted(Vec<EvictedConnection>),
}

/// 网关连接集合 `gw:conns:{gateway_id}`（约定见 `flare_im_core_service_kit::gateway::lease`）。
fn gateway_conns_key(gateway_id: &str) -> String {
    flare_im_core_service_kit::gateway::lease::conns_key(gateway_id)
}

/// 会话在网关连接集合里的成员：能定位回 `session:{app}:{user}` 里的那个字段。
fn gateway_member(app_id: &str, user_id: &str, session_field: &str) -> String {
    flare_im_core_service_kit::gateway::lease::connection_member(app_id, user_id, session_field)
}

const UNINDEX_IF_ABSENT: &str = r#"
for _, raw in ipairs(redis.call('HVALS', KEYS[1])) do
  local rec = cjson.decode(raw)
  if rec.app_id == ARGV[1] and rec.device_id == ARGV[2] then return 0 end
end
return redis.call('SREM', KEYS[2], ARGV[3])
"#;

impl RedisConversationRepository {
    pub fn new(client: Arc<redis::Client>, settings: RedisSessionSettings) -> Self {
        let redis = shared_connection(client.as_ref().clone());
        let kick_redis = if settings.kick_redis_url == settings.redis_url {
            redis.clone()
        } else {
            match redis::Client::open(settings.kick_redis_url.as_str()) {
                Ok(kick_client) => shared_connection(kick_client),
                Err(error) => {
                    tracing::warn!(
                        %error,
                        "invalid kick redis url; KickApp will publish on the session redis instead"
                    );
                    redis.clone()
                }
            }
        };
        Self {
            commands: None,
            redis,
            kick_redis,
            settings,
        }
    }

    pub(crate) fn connection_key(app_id: &str, user_id: &str) -> String {
        format!("{}:{}:{}", CONNECTION_KEY_PREFIX, app_id, user_id)
    }

    fn identity_revocations_key(app: &str, user: &str) -> String {
        // Length framing avoids app/user delimiter aliasing.
        format!(
            "identity:revoked:{}:{}:{}:{}",
            app.len(),
            app,
            user.len(),
            user
        )
    }

    fn app_sessions_key(app_id: &str) -> String {
        format!("{}:{}", APP_SESSIONS_KEY_PREFIX, app_id)
    }

    fn ttl(&self) -> i64 {
        self.settings.ttl_seconds as i64
    }

    /// 会话删除后同步索引：同一 (user, device) 若还有其他会话则保留成员。
    fn unindex_if_last(
        pipe: &mut redis::Pipeline,
        user_id: &str,
        remaining: &[RedisConnectionRecord],
        removed: &RedisConnectionRecord,
    ) {
        let still_online = remaining.iter().any(|r| {
            r.device_id == removed.device_id && r.conversation_id != removed.conversation_id
        });
        if !still_online {
            pipe.srem(
                Self::app_sessions_key(&removed.app_id),
                app_session_member(user_id, &removed.device_id),
            )
            .ignore();
        }
    }

    async fn connection(&self) -> Result<ConnectionManager> {
        self.redis.get().await.map_err(|e| {
            flare_im_server_runtime::error::FlareError::system(format!("redis connection: {}", e))
        })
    }

    async fn kick_connection(&self) -> Result<ConnectionManager> {
        self.kick_redis.get().await.map_err(|e| {
            flare_im_server_runtime::error::FlareError::system(format!("redis connection: {}", e))
        })
    }

    fn to_timestamp(seconds: i64) -> Option<DateTime<Utc>> {
        Utc.timestamp_opt(seconds, 0).single()
    }

    fn record_from_connection(session: &Connection) -> RedisConnectionRecord {
        RedisConnectionRecord {
            app_id: session.app_id().to_string(),
            identity_session_id: session.identity_session_id().map(str::to_owned),
            conversation_id: session.id().as_str().to_string(),
            gateway_id: session.gateway_id().to_string(),
            server_id: session.server_id().to_string(),
            device_id: session.device_id().as_str().to_string(),
            device_platform: session.device_platform().to_string(),
            connection_id: session.id().as_str().to_string(),
            created_at: session.created_at().timestamp_millis(),
            last_seen: session.last_heartbeat_at().timestamp(),
            device_priority: session.device_priority().as_i32(),
            token_version: session.token_version().value(),
            app_state: session.app_state(),
            attention: session.attention(),
            state_since_ms: session.state_since().timestamp_millis(),
            badge: session.badge(),
        }
    }

    fn parse_record(payload: &str) -> Result<RedisConnectionRecord> {
        serde_json::from_str(payload).map_err(|e| {
            flare_im_server_runtime::error::FlareError::system(format!(
                "invalid session payload: {}",
                e
            ))
        })
    }

    fn records_from_values(values: HashMap<String, String>) -> Result<Vec<RedisConnectionRecord>> {
        values
            .into_values()
            .map(|payload| Self::parse_record(&payload))
            .collect()
    }

    fn connection_from_record(
        user_id: &UserId,
        record: RedisConnectionRecord,
    ) -> Result<Connection> {
        let conversation_id = ConnectionId::from_string(record.conversation_id)
            .map_err(|e| flare_im_server_runtime::error::FlareError::system((e).to_string()))?;
        let device_id = DeviceId::new(record.device_id)
            .map_err(|e| flare_im_server_runtime::error::FlareError::system((e).to_string()))?;
        let last_seen = Self::to_timestamp(record.last_seen).ok_or_else(|| {
            flare_im_server_runtime::error::FlareError::system(
                "invalid last_seen timestamp".to_string(),
            )
        })?;

        let identity_session_id = record.identity_session_id;
        let created_at = Utc
            .timestamp_millis_opt(record.created_at)
            .single()
            .unwrap_or(last_seen);
        let state_since = Utc
            .timestamp_millis_opt(record.state_since_ms)
            .single()
            .unwrap_or(created_at);
        Ok(Connection::reconstitute(
            conversation_id,
            user_id.clone(),
            device_id,
            record.app_id,
            record.device_platform,
            record.server_id,
            record.gateway_id,
            DevicePriority::from_i32(record.device_priority),
            TokenVersion::from(record.token_version),
            None,
            created_at,
            last_seen,
        )
        .with_identity_session_id(identity_session_id)
        .with_device_state(
            record.app_state,
            record.attention,
            state_since,
            record.badge,
        ))
    }

    /// 写一条推送闸门的设备信号。只是提示：写不进去不影响登录与上报本身，闸门最多晚一点才知道
    /// 设备回过前台、或者角标基线变了，所以只记日志。
    async fn mark_push_device_signal(
        conn: &mut ConnectionManager,
        app_id: &str,
        user_id: &str,
        device_id: &str,
        signal: PushDeviceSignal,
    ) {
        let (prefix, value_prefix) = match signal {
            PushDeviceSignal::Active => (PUSH_DEVICE_ACTIVE_KEY_PREFIX, String::new()),
            PushDeviceSignal::BadgeBase(badge) => {
                (PUSH_DEVICE_BADGE_KEY_PREFIX, format!("{badge}:"))
            }
        };
        let marked: redis::RedisResult<i32> = redis::Script::new(MARK_PUSH_DEVICE_SIGNAL_SCRIPT)
            .key(push_device_signal_key(prefix, app_id, user_id, device_id))
            .arg(value_prefix)
            .arg(PUSH_DEVICE_SIGNAL_TTL_MS)
            .invoke_async(conn)
            .await;
        if let Err(error) = marked {
            tracing::warn!(
                %error,
                app_id,
                user_id,
                device_id,
                "push device signal not recorded"
            );
        }
    }

    async fn load_user_records(
        &self,
        conn: &mut ConnectionManager,
        app_id: &str,
        user_id: &str,
    ) -> Result<Vec<RedisConnectionRecord>> {
        let key = Self::connection_key(app_id, user_id);
        let values: HashMap<String, String> = conn.hgetall(&key).await.map_err(|e| {
            flare_im_server_runtime::error::FlareError::system(format!("operation failed: {}", e))
        })?;
        let records = Self::records_from_values(values)?;
        if records.iter().any(|record| record.app_id != app_id) {
            return Err(flare_im_server_runtime::error::FlareError::system(
                "session app mismatch",
            ));
        }
        Ok(records)
    }
}

impl ConversationRepository for RedisConversationRepository {
    async fn plan_staff_kick(
        &self,
        command: &crate::domain::write_repo::staff_kick::StaffKick<'_>,
    ) -> Result<crate::domain::write_repo::staff_kick::KickPlan> {
        self.persist_staff_kick(command).await
    }

    async fn confirm_staff_kick(&self, command_id: &str) -> Result<bool> {
        self.advance_command(command_id).await
    }

    async fn save_connection(&self, session: &Connection) -> Result<()> {
        let mut conn = self.connection().await?;
        let key = Self::connection_key(session.app_id(), session.user_id().as_str());
        let record = Self::record_from_connection(session);
        let value = serde_json::to_string(&record).map_err(|e| {
            flare_im_server_runtime::error::FlareError::system(format!(
                "serialize session payload: {}",
                e
            ))
        })?;
        let app_key = Self::app_sessions_key(&record.app_id);
        let ttl = self.ttl();
        // 会话哈希与应用索引同一管道写入、同一 TTL：索引永远不比会话活得久。
        let _: () = redis::pipe()
            .atomic()
            .hset(&key, session.id().as_str(), value)
            .ignore()
            .expire(&key, ttl)
            .ignore()
            .sadd(
                &app_key,
                app_session_member(session.user_id().as_str(), &record.device_id),
            )
            .ignore()
            .expire(&app_key, ttl)
            .ignore()
            .sadd(
                gateway_conns_key(&record.gateway_id),
                gateway_member(
                    &record.app_id,
                    session.user_id().as_str(),
                    session.id().as_str(),
                ),
            )
            .ignore()
            .query_async(&mut conn)
            .await
            .map_err(|e| {
                flare_im_server_runtime::error::FlareError::system(format!(
                    "operation failed: {}",
                    e
                ))
            })?;
        Ok(())
    }

    async fn admit_connection(
        &self,
        session: &Connection,
        gateway_connection_id: &str,
        strategy: DeviceConflictStrategy,
        max_devices: u32,
    ) -> Result<Vec<EvictedConnection>> {
        if gateway_connection_id.is_empty() {
            return Err(flare_im_server_runtime::error::FlareError::system(
                "authenticated gateway connection ID is required",
            ));
        }
        let mut record = Self::record_from_connection(session);
        record.connection_id = gateway_connection_id.to_owned();
        let payload = serde_json::to_string(&record).map_err(|e| {
            flare_im_server_runtime::error::FlareError::system(format!(
                "serialize session payload: {e}"
            ))
        })?;
        let mut conn = self.connection().await?;
        let script = redis::Script::new(ADMIT_CONNECTION_SCRIPT);
        // 被挤掉的记录可能在别的网关上：第一次只声明新连接所在网关的集合（重连回同一网关是常态），
        // 脚本报出缺的网关后带上重试。
        let mut other_gateways: Vec<String> = Vec::new();
        for _ in 0..ADMIT_ATTEMPTS {
            let mut invocation = script.prepare_invoke();
            invocation
                .key(Self::connection_key(
                    session.app_id(),
                    session.user_id().as_str(),
                ))
                .key(Self::app_sessions_key(session.app_id()))
                .key(gateway_conns_key(&record.gateway_id))
                .key(Self::identity_revocations_key(
                    session.app_id(),
                    session.user_id().as_str(),
                ));
            for gateway in &other_gateways {
                invocation.key(gateway_conns_key(gateway));
            }
            invocation
                .arg(session.id().as_str())
                .arg(&payload)
                .arg(self.ttl())
                .arg(admission_strategy_code(strategy))
                .arg(max_devices)
                .arg(app_session_member_prefix(session.user_id().as_str()))
                .arg(session.user_id().as_str())
                .arg(flare_im_core_service_kit::gateway::lease::CONNS_KEY_PREFIX);
            let encoded: String = invocation.invoke_async(&mut conn).await.map_err(|e| {
                flare_im_server_runtime::error::FlareError::system(format!(
                    "atomic session admission failed: {e}"
                ))
            })?;
            let reply: AdmissionReply = serde_json::from_str(&encoded).map_err(|e| {
                flare_im_server_runtime::error::FlareError::system(format!(
                    "invalid admission result: {e}"
                ))
            })?;
            match reply {
                AdmissionReply::Evicted(evicted) => {
                    if session.app_state() == DeviceAppState::Active {
                        Self::mark_push_device_signal(
                            &mut conn,
                            session.app_id(),
                            session.user_id().as_str(),
                            session.device_id().as_str(),
                            PushDeviceSignal::Active,
                        )
                        .await;
                    }
                    return Ok(evicted);
                }
                AdmissionReply::RetryWith { retry_with } => {
                    for gateway in retry_with {
                        if gateway != record.gateway_id && !other_gateways.contains(&gateway) {
                            other_gateways.push(gateway);
                        }
                    }
                }
            }
        }
        Err(flare_im_server_runtime::error::FlareError::system(
            "atomic session admission kept racing with logins on other gateways",
        ))
    }

    async fn remove_connection(
        &self,
        app_id: &str,
        conversation_id: &ConnectionId,
        user_id: &UserId,
    ) -> Result<()> {
        let mut conn = self.connection().await?;
        let key = Self::connection_key(app_id, user_id.as_str());
        let records = self
            .load_user_records(&mut conn, app_id, user_id.as_str())
            .await?;
        let mut pipe = redis::pipe();
        pipe.atomic().hdel(&key, conversation_id.as_str()).ignore();
        if let Some(removed) = records
            .iter()
            .find(|r| r.conversation_id == conversation_id.as_str())
        {
            Self::unindex_if_last(&mut pipe, user_id.as_str(), &records, removed);
            // 与会话哈希同一事务移出网关连接集合
            pipe.srem(
                gateway_conns_key(&removed.gateway_id),
                gateway_member(app_id, user_id.as_str(), conversation_id.as_str()),
            )
            .ignore();
        }
        let _: () = pipe.query_async(&mut conn).await.map_err(|e| {
            flare_im_server_runtime::error::FlareError::system(format!("operation failed: {}", e))
        })?;
        tracing::info!(conversation_id = %conversation_id.as_ref(), user_id = %user_id.as_ref(), "session removed from redis");
        Ok(())
    }

    async fn remove_connection_for_kick(
        &self,
        app: &str,
        session: &ConnectionId,
        user: &UserId,
        reason: &str,
    ) -> Result<Option<String>> {
        let mut conn = self.connection().await?;
        let raw: Option<String> = conn
            .hget(Self::connection_key(app, user.as_str()), session.as_str())
            .await
            .map_err(|_| {
                flare_im_server_runtime::flare_err!(
                    flare_im_server_runtime::error::ErrorCode::DatabaseError,
                    "kick session lookup failed"
                )
            })?;
        let Some(raw) = raw else {
            return Ok(None);
        };
        let record = Self::parse_record(&raw)?;
        if record.app_id != app || record.connection_id.is_empty() {
            return Err(flare_im_server_runtime::flare_err!(
                flare_im_server_runtime::error::ErrorCode::PermissionDenied,
                "kick session mismatch"
            ));
        }
        if let Some(evidence) = flare_im_core_service_kit::audit_effects::durable::pending_evidence(
            app,
            "online_connection",
            &record.connection_id,
            "retire",
        )
        .map_err(|_| {
            flare_im_server_runtime::error::FlareError::system("kick attribution rejected")
        })? {
            let id = self
                .prepare_command(app, user.as_str(), &record, reason, &evidence)
                .await?;
            if self.advance_command(&id).await? {
                return Ok(Some(record.connection_id));
            }
            return Err(flare_im_server_runtime::flare_err!(
                flare_im_server_runtime::error::ErrorCode::ServiceUnavailable,
                KICK_PENDING_CONFIRMATION
            ));
        }
        // Failed publication leaves the exact session available for retry. The
        // signal only names this physical socket; a later same-device login is safe.
        self.broadcast_user_kick(
            app,
            user.as_str(),
            Some(&record.device_id),
            Some(&record.connection_id),
            reason,
        )
        .await?;
        redis::Script::new(REMOVE_FOR_KICK)
            .key(Self::connection_key(app, user.as_str()))
            .key(Self::app_sessions_key(app))
            .key(gateway_conns_key(&record.gateway_id))
            .arg(session.as_str())
            .arg(app)
            .arg(app_session_member_prefix(user.as_str()))
            .arg(&record.connection_id)
            .arg(gateway_member(app, user.as_str(), session.as_str()))
            .invoke_async(&mut conn)
            .await
            .map_err(|_| {
                flare_im_server_runtime::flare_err!(
                    flare_im_server_runtime::error::ErrorCode::DatabaseError,
                    "conditional session removal failed"
                )
            })
    }

    async fn revoke_identity_sessions(
        &self,
        app: &str,
        user: &UserId,
        session_ids: &[String],
        cutoff_ms: i64,
        request_id: &str,
        actor_id: &str,
        signing_key_id: &str,
    ) -> Result<u32> {
        let mut conn = self.connection().await?;
        // Session IDs are immutable UUIDs. Extending this set's retention never
        // affects later sessions, unlike a moving user/time revocation boundary.
        if !session_ids.is_empty() {
            let _: () = redis::pipe()
                .atomic()
                .sadd(
                    Self::identity_revocations_key(app, user.as_str()),
                    session_ids,
                )
                .ignore()
                .expire(
                    Self::identity_revocations_key(app, user.as_str()),
                    2_592_000,
                )
                .ignore()
                .query_async(&mut conn)
                .await
                .map_err(|error| {
                    flare_im_server_runtime::error::FlareError::system(format!(
                        "identity revocation persistence failed: {error}"
                    ))
                })?;
        }
        let records = self
            .load_user_records(&mut conn, app, user.as_str())
            .await?;
        let mut kicked = 0u32;
        for record in records {
            // A connection without a sid predates authoritative sid propagation and is matched
            // by the cutoff. Do not refresh the cutoff on a retry or infer a sid from device
            // metadata. The rule lives on the aggregate: the domain service applies the same one
            // to decide whose push bindings go with these sessions.
            let revoked = Connection::identity_revocation_covers(
                record.identity_session_id.as_deref(),
                record.created_at,
                session_ids,
                cutoff_ms,
            );
            if revoked {
                // Security delivery requires the exact gateway receiver ACK, even
                // without a Staff task scope. A PUBLISH count is never completion.
                let evidence = serde_json::json!({
                    "event":flare_im_core_service_kit::audit_effects::EFFECT_EVENT,
                    "request_id":request_id,"at_ms":chrono::Utc::now().timestamp_millis(),
                    "scope":app,"source":"signaling-online","actor_id":actor_id,
                    "actor_type":"service","credential_id":format!("internal-key:{signing_key_id}"),"permission":null,"aggregate":"online_connection",
                    "aggregate_id":record.connection_id,"action":"retire","outcome":"committed",
                })
                .to_string();
                let command = self
                    .prepare_command(app, user.as_str(), &record, "TOKEN_REVOKED", &evidence)
                    .await?;
                if !self.advance_command(&command).await? {
                    return Err(flare_im_server_runtime::flare_err!(
                        flare_im_server_runtime::error::ErrorCode::ServiceUnavailable,
                        "identity connection retirement pending receiver confirmation"
                    ));
                }
                kicked += 1;
            }
        }
        Ok(kicked)
    }

    async fn touch_connection(
        &self,
        app_id: &str,
        conversation_id: &ConnectionId,
        user_id: &UserId,
    ) -> Result<()> {
        let mut conn = self.connection().await?;
        // Read/modify/write atomically: an in-flight heartbeat cannot reinsert a
        // retired record after its physical gateway has acknowledged the kick.
        let touched: i32 = redis::Script::new(
            r#"
local raw = redis.call('HGET',KEYS[1],ARGV[1])
if not raw then return 0 end
local rec = cjson.decode(raw)
if rec.app_id ~= ARGV[2] then return redis.error_reply('session app mismatch') end
if type(rec.identity_session_id) == 'string' and rec.identity_session_id ~= ''
    and redis.call('SISMEMBER',KEYS[3],rec.identity_session_id) == 1 then
  return redis.error_reply('TOKEN_REVOKED')
end
rec.last_seen = tonumber(ARGV[3])
redis.call('HSET',KEYS[1],ARGV[1],cjson.encode(rec))
redis.call('EXPIRE',KEYS[1],ARGV[4])
redis.call('EXPIRE',KEYS[2],ARGV[4])
return 1
"#,
        )
        .key(Self::connection_key(app_id, user_id.as_str()))
        .key(Self::app_sessions_key(app_id))
        .key(Self::identity_revocations_key(app_id, user_id.as_str()))
        .arg(conversation_id.as_str())
        .arg(app_id)
        .arg(Utc::now().timestamp())
        .arg(self.ttl())
        .invoke_async(&mut conn)
        .await
        .map_err(|_| {
            flare_im_server_runtime::error::FlareError::system(
                "connection heartbeat unavailable or revoked",
            )
        })?;
        if touched != 1 {
            return Err(flare_im_server_runtime::error::FlareError::system(
                "connection not found",
            ));
        }
        Ok(())
    }

    async fn report_device_state(
        &self,
        app_id: &str,
        conversation_id: &ConnectionId,
        user_id: &UserId,
        update: DeviceStateUpdate,
    ) -> Result<bool> {
        let mut conn = self.connection().await?;
        let device_id: Option<String> = redis::Script::new(REPORT_DEVICE_STATE_SCRIPT)
            .key(Self::connection_key(app_id, user_id.as_str()))
            .arg(conversation_id.as_str())
            .arg(app_id)
            .arg(update.app_state.as_str())
            .arg(update.attention.as_str())
            .arg(update.badge)
            .invoke_async(&mut conn)
            .await
            .map_err(|e| {
                flare_im_server_runtime::error::FlareError::system(format!(
                    "device state report failed: {e}"
                ))
            })?;
        let Some(device_id) = device_id else {
            return Ok(false);
        };
        let signal = if update.app_state == DeviceAppState::Active {
            PushDeviceSignal::Active
        } else {
            PushDeviceSignal::BadgeBase(update.badge)
        };
        Self::mark_push_device_signal(&mut conn, app_id, user_id.as_str(), &device_id, signal)
            .await;
        Ok(true)
    }

    async fn fetch_statuses(
        &self,
        app_id: &str,
        user_ids: &[String],
    ) -> Result<HashMap<String, OnlineStatusRecord>> {
        if user_ids.is_empty() {
            return Ok(HashMap::new());
        }

        let mut conn = self.connection().await?;
        let mut pipe = redis::pipe();
        for user_id in user_ids {
            pipe.cmd("HGETALL")
                .arg(Self::connection_key(app_id, user_id));
        }

        let records_by_user: Vec<HashMap<String, String>> =
            pipe.query_async(&mut conn).await.map_err(|e| {
                flare_im_server_runtime::error::FlareError::system(format!(
                    "fetch statuses pipeline failed: {}",
                    e
                ))
            })?;

        let mut result = HashMap::new();
        for (user_id, values) in user_ids.iter().zip(records_by_user) {
            let records = Self::records_from_values(values)?;
            if records.iter().any(|record| record.app_id != app_id) {
                return Err(flare_im_server_runtime::error::FlareError::system(
                    "session app mismatch",
                ));
            }
            if let Some(latest) = records.into_iter().max_by_key(|record| record.last_seen) {
                let last_seen = Self::to_timestamp(latest.last_seen);
                result.insert(
                    user_id.clone(),
                    OnlineStatusRecord {
                        online: true,
                        server_id: latest.server_id,
                        gateway_id: Some(latest.gateway_id),
                        cluster_id: None,
                        last_seen,
                        device_id: Some(latest.device_id),
                        device_platform: Some(latest.device_platform),
                    },
                );
            }
        }

        Ok(result)
    }

    async fn get_user_connections(
        &self,
        app_id: &str,
        user_id: &UserId,
    ) -> Result<Vec<Connection>> {
        let mut conn = self.connection().await?;
        self.load_user_records(&mut conn, app_id, user_id.as_str())
            .await?
            .into_iter()
            .filter(|record| record.app_id == app_id)
            .map(|record| Self::connection_from_record(user_id, record))
            .collect()
    }

    async fn remove_user_connections(
        &self,
        app_id: &str,
        user_id: &UserId,
        device_ids: Option<&[DeviceId]>,
    ) -> Result<()> {
        let mut conn = self.connection().await?;
        let key = Self::connection_key(app_id, user_id.as_str());
        let records = self
            .load_user_records(&mut conn, app_id, user_id.as_str())
            .await?;
        let mut pipe = redis::pipe();
        pipe.atomic();

        if let Some(device_ids) = device_ids {
            for record in records
                .iter()
                .filter(|r| device_ids.iter().any(|d| d.as_str() == r.device_id))
            {
                pipe.hdel(&key, &record.conversation_id).ignore();
                pipe.srem(
                    Self::app_sessions_key(&record.app_id),
                    app_session_member(user_id.as_str(), &record.device_id),
                )
                .ignore();
                pipe.srem(
                    gateway_conns_key(&record.gateway_id),
                    gateway_member(app_id, user_id.as_str(), &record.conversation_id),
                )
                .ignore();
            }
        } else {
            pipe.del(&key).ignore();
            for record in &records {
                pipe.srem(
                    Self::app_sessions_key(&record.app_id),
                    app_session_member(user_id.as_str(), &record.device_id),
                )
                .ignore();
                pipe.srem(
                    gateway_conns_key(&record.gateway_id),
                    gateway_member(app_id, user_id.as_str(), &record.conversation_id),
                )
                .ignore();
            }
        }

        let _: () = pipe.query_async(&mut conn).await.map_err(|e| {
            flare_im_server_runtime::error::FlareError::system(format!("operation failed: {}", e))
        })?;

        Ok(())
    }

    async fn get_connection_by_device(
        &self,
        app_id: &str,
        user_id: &UserId,
        device_id: &DeviceId,
    ) -> Result<Option<Connection>> {
        let sessions = self.get_user_connections(app_id, user_id).await?;
        Ok(sessions
            .into_iter()
            .find(|s| s.device_id().as_str() == device_id.as_str()))
    }

    async fn list_user_connections(&self, ctx: &SrvContext) -> Result<Vec<Connection>> {
        let app_id = ctx.app_id().ok_or_else(|| {
            flare_im_server_runtime::error::FlareError::system("app_id is required in context")
        })?;
        let user_id = ctx.user_id().ok_or_else(|| {
            flare_im_server_runtime::error::FlareError::system(
                "user_id is required in context".to_string(),
            )
        })?;
        let user_id_vo = UserId::new(user_id.to_string())
            .map_err(|e| flare_im_server_runtime::error::FlareError::system((e).to_string()))?;
        self.get_user_connections(app_id, &user_id_vo).await
    }

    async fn scan_app_sessions(
        &self,
        app_id: &str,
        cursor: u64,
        count: usize,
    ) -> Result<(u64, Vec<String>)> {
        let mut conn = self.connection().await?;
        let (next, members): (u64, Vec<String>) = redis::cmd("SSCAN")
            .arg(Self::app_sessions_key(app_id))
            .arg(cursor)
            .arg("COUNT")
            .arg(count.max(1))
            .query_async(&mut conn)
            .await
            .map_err(|e| {
                flare_im_server_runtime::error::FlareError::system(format!(
                    "operation failed: {}",
                    e
                ))
            })?;
        Ok((next, members))
    }

    async fn unindex_app_session(&self, app_id: &str, member: &str) -> Result<()> {
        let mut conn = self.connection().await?;
        if let Some((user, device)) = crate::domain::write_repo::parse_app_session_member(member) {
            let _: usize = redis::Script::new(UNINDEX_IF_ABSENT)
                .key(Self::connection_key(app_id, user))
                .key(Self::app_sessions_key(app_id))
                .arg(app_id)
                .arg(device)
                .arg(member)
                .invoke_async(&mut conn)
                .await
                .map_err(|_| {
                    flare_im_server_runtime::flare_err!(
                        flare_im_server_runtime::error::ErrorCode::DatabaseError,
                        "conditional index cleanup failed"
                    )
                })?;
            return Ok(());
        }
        let _: usize = conn
            .srem(Self::app_sessions_key(app_id), member)
            .await
            .map_err(|e| {
                flare_im_server_runtime::error::FlareError::system(format!(
                    "operation failed: {}",
                    e
                ))
            })?;
        Ok(())
    }

    async fn broadcast_user_kick(
        &self,
        app_id: &str,
        user_id: &str,
        device_id: Option<&str>,
        connection_id: Option<&str>,
        reason: &str,
    ) -> Result<()> {
        let mut conn = self.kick_connection().await?;
        let signal = KickSignal {
            app_id: app_id.to_owned(),
            user_id: user_id.to_owned(),
            device_id: device_id.map(str::to_owned),
            connection_id: connection_id.map(str::to_owned),
            reason: Some(reason.to_owned()),
        };
        let payload = serde_json::to_string(&signal).map_err(|e| {
            flare_im_server_runtime::error::FlareError::system(format!(
                "serialize kick signal: {e}"
            ))
        })?;
        let _: () = conn
            .publish(&self.settings.kick_channel, payload)
            .await
            .map_err(|e| {
                flare_im_server_runtime::error::FlareError::system(format!(
                    "operation failed: {}",
                    e
                ))
            })?;
        Ok(())
    }

    /// 发到 kick 频道旁边的 `{namespace}:attention`，网关在同一个 Redis 上订阅。
    async fn broadcast_device_attention(
        &self,
        app_id: &str,
        user_id: &str,
        attentive_devices: &[String],
    ) -> Result<()> {
        use flare_im_core_service_kit::device_attention::{
            DeviceAttention, attention_channel_of_kick,
        };
        let payload = serde_json::to_string(&DeviceAttention {
            app_id: app_id.to_owned(),
            user_id: user_id.to_owned(),
            attentive_devices: attentive_devices.to_vec(),
        })
        .map_err(|e| {
            flare_im_server_runtime::error::FlareError::system(format!(
                "serialize device attention: {e}"
            ))
        })?;
        let mut conn = self.kick_connection().await?;
        let _: () = conn
            .publish(
                attention_channel_of_kick(&self.settings.kick_channel),
                payload,
            )
            .await
            .map_err(|e| {
                flare_im_server_runtime::error::FlareError::system(format!(
                    "publish device attention: {e}"
                ))
            })?;
        Ok(())
    }
}

#[path = "kick_commands.rs"]
mod kick_commands;
#[path = "staff_kick.rs"]
mod staff_kick;

#[cfg(test)]
mod admission_tests;

/// 在线状态发布者实现（基于 Redis Pub/Sub）
pub struct RedisPresencePublisher {
    redis: Arc<SharedRedisConnection>,
}

impl RedisPresencePublisher {
    pub fn new(client: Arc<redis::Client>) -> Self {
        Self {
            redis: shared_connection(client.as_ref().clone()),
        }
    }

    async fn connection(&self) -> Result<ConnectionManager> {
        self.redis.get().await.map_err(|e| {
            flare_im_server_runtime::error::FlareError::system(format!("redis connection: {}", e))
        })
    }

    fn presence_channel(app_id: &str, user_id: &str) -> String {
        format!("presence:{}:{}", app_id, user_id)
    }
}

impl crate::domain::ports::presence::PresencePublisher for RedisPresencePublisher {
    async fn publish_presence_event(&self, app_id: &str, event: PresenceChangeEvent) -> Result<()> {
        let mut conn = self.connection().await?;
        let value = serde_json::json!({
            "online": event.status.online,
            "server_id": event.status.server_id,
            "cluster_id": event.status.cluster_id.clone().unwrap_or_default(),
            "last_seen": event
                .status
                .last_seen
                .map_or_else(|| chrono::Utc::now().timestamp(), |at| at.timestamp()),
            "device_id": event.status.device_id.clone().unwrap_or_default(),
            "device_platform": event.status.device_platform.clone().unwrap_or_default(),
            "gateway_id": event.status.gateway_id.clone().unwrap_or_default(),
            "occurred_at": event.occurred_at.timestamp(),
            "conflict_action": event.conflict_action.unwrap_or(0),
            "reason": event.reason.clone().unwrap_or_default(),
        });
        let user_id = event.user_id.clone();
        let payload = prost::Message::encode_to_vec(
            &flare_im_core_protocol_grpc::signaling::online::PresenceEvent::from(event),
        );
        let _: () = conn
            .publish(format!("presence_events:{app_id}"), payload)
            .await
            .map_err(|e| {
                flare_im_server_runtime::error::FlareError::system(format!(
                    "operation failed: {}",
                    e
                ))
            })?;
        if !user_id.trim().is_empty() {
            let _: () = conn
                .publish(Self::presence_channel(app_id, &user_id), value.to_string())
                .await
                .map_err(|e| {
                    flare_im_server_runtime::error::FlareError::system(format!(
                        "operation failed: {}",
                        e
                    ))
                })?;
        }
        Ok(())
    }

    async fn publish_user_presence_event(
        &self,
        app_id: &str,
        event: UserPresenceChange,
    ) -> Result<()> {
        let mut conn = self.connection().await?;
        let payload = prost::Message::encode_to_vec(
            &flare_im_core_protocol_grpc::signaling::online::UserPresenceEvent::from(event),
        );
        let _: () = conn
            .publish(format!("user_presence_events:{app_id}"), payload)
            .await
            .map_err(|e| {
                flare_im_server_runtime::error::FlareError::system(format!(
                    "operation failed: {}",
                    e
                ))
            })?;
        Ok(())
    }
}

#[cfg(test)]
mod tests;
