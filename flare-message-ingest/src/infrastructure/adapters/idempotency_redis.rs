//! [`IngestIdempotencyStore`] 的 Redis 实现：用 `SET key val NX EX` 原子占位，按 `client_msg_id` 去重重发。
//!
//! 状态机（值约定）：
//! - 占位中：`"PENDING"`（短 TTL `reserve_ttl`，覆盖一次发送处理时长）。
//! - 完成：`"<server_id>|<conversation_seq>|<durability>"`，平台代发卡另带 `"|<fingerprint>"`（签名请求
//!   摘要）（长 TTL `result_ttl`，覆盖合理重试窗口）。
//!
//! `begin` 先 `SET NX`：成功 = 首次([`Fresh`]); 失败则 `GET` 判定 [`Replay`] 或 [`InFlight`]。

use std::sync::Arc;

use async_trait::async_trait;
use redis::aio::ConnectionManager;
use tokio::sync::OnceCell;

use crate::domain::aggregate::SendAckDurability;
use crate::domain::ports::{IdempotencyBegin, IdempotentRecord, IngestIdempotencyStore};
use flare_im_server_runtime::error::{FlareError, Result};

pub(super) const PENDING_MARKER: &str = "PENDING";

/// 占位 TTL 默认值（秒，`FLARE_CORE_INGEST_IDEMPOTENCY_RESERVE_TTL_SECS`）：覆盖一次发送的处理时长。
pub const DEFAULT_IDEMPOTENCY_RESERVE_TTL_SECS: u64 = 180;
/// 结果 TTL 默认值（秒，`FLARE_CORE_INGEST_IDEMPOTENCY_RESULT_TTL_SECS`）：去重窗口。
pub const DEFAULT_IDEMPOTENCY_RESULT_TTL_SECS: u64 = 3_600;
/// 结果 TTL 的下限（秒），是对上游可靠重投的承诺（MIG-06）。
///
/// 首发已被接受而结果没回到上游时，上游用同一个 `client_msg_id` 重投，靠这里折叠成同一条消息；
/// 重投落在去重窗口之外就会生成第二条。最长的上游是业务集成服务的 outbox：同一行最多投递 12 次，按其
/// 退避、租约与投递超时算最坏跨度约 2391 s（假定没有积压；Core 停机期间大量行同时到期时会更长），
/// flare-im `outbox_dispatcher` 的门禁按本下限校验它。配置低于下限时启动告警。
pub const MIN_IDEMPOTENCY_RESULT_TTL_SECS: u64 = 2_700;

// MIG-06 构建门禁：默认去重窗口不短于下限；占位 TTL 只管一次处理，不能拿来充当去重窗口。
const _: () = assert!(DEFAULT_IDEMPOTENCY_RESULT_TTL_SECS >= MIN_IDEMPOTENCY_RESULT_TTL_SECS);
const _: () = assert!(DEFAULT_IDEMPOTENCY_RESERVE_TTL_SECS < MIN_IDEMPOTENCY_RESULT_TTL_SECS);

pub struct RedisIngestIdempotencyStore {
    client: Arc<redis::Client>,
    connection: OnceCell<ConnectionManager>,
    /// 占位 TTL（秒）：须 ≥ 单次发送处理时长，避免慢发送被并发重试误判为可重试。
    reserve_ttl_secs: u64,
    /// 结果 TTL（秒）：须 ≥ 合理重试窗口（含离线重连后补发）。
    result_ttl_secs: u64,
}

impl RedisIngestIdempotencyStore {
    pub fn new(client: Arc<redis::Client>, reserve_ttl_secs: u64, result_ttl_secs: u64) -> Self {
        Self {
            client,
            connection: OnceCell::new(),
            reserve_ttl_secs: reserve_ttl_secs.max(1),
            result_ttl_secs: result_ttl_secs.max(1),
        }
    }

    async fn connection(&self) -> Result<ConnectionManager> {
        let manager = self
            .connection
            .get_or_try_init(|| async {
                self.client
                    .get_connection_manager()
                    .await
                    .map_err(|e| FlareError::system(e.to_string()))
            })
            .await?;
        Ok(manager.clone())
    }

    pub(super) fn encode(record: &IdempotentRecord) -> String {
        let mut encoded = format!(
            "{}|{}|{}",
            record.server_id, record.conversation_seq, record.durability as i32
        );
        if !record.fingerprint.is_empty() {
            encoded.push('|');
            encoded.push_str(&record.fingerprint);
        }
        encoded
    }

    fn decode(value: &str) -> Option<IdempotentRecord> {
        let mut parts = value.split('|');
        let server_id = parts.next()?;
        let seq = parts.next()?;
        if server_id.is_empty() {
            return None;
        }
        let conversation_seq = seq.parse::<u64>().ok()?;
        let durability = parts
            .next()
            .and_then(|raw| raw.parse::<i32>().ok())
            .and_then(SendAckDurability::from_code)
            .unwrap_or(SendAckDurability::Persisted);
        let fingerprint = parts.next().unwrap_or_default().to_string();
        if parts.next().is_some() {
            return None;
        }
        Some(IdempotentRecord {
            server_id: server_id.to_string(),
            conversation_seq,
            durability,
            fingerprint,
        })
    }
}

#[async_trait]
impl IngestIdempotencyStore for RedisIngestIdempotencyStore {
    async fn begin(&self, key: &str) -> Result<IdempotencyBegin> {
        let mut conn = self.connection().await?;
        // SET key PENDING NX EX reserve_ttl —— 原子占位。成功返回 "OK"，已存在返回 nil。
        let set: Option<String> = redis::cmd("SET")
            .arg(key)
            .arg(PENDING_MARKER)
            .arg("NX")
            .arg("EX")
            .arg(self.reserve_ttl_secs)
            .query_async(&mut conn)
            .await
            .map_err(|e| FlareError::system(e.to_string()))?;
        if set.is_some() {
            return Ok(IdempotencyBegin::Fresh);
        }
        // 已存在：读取判定是完成结果还是处理中。
        let existing: Option<String> = redis::cmd("GET")
            .arg(key)
            .query_async(&mut conn)
            .await
            .map_err(|e| FlareError::system(e.to_string()))?;
        match existing {
            // 占位与 GET 之间过期（极少见）：视为首次，重新占位以避免漏处理。
            None => self.begin(key).await,
            Some(value) if value == PENDING_MARKER => Ok(IdempotencyBegin::InFlight),
            Some(value) => match Self::decode(&value) {
                Some(record) => Ok(IdempotencyBegin::Replay(record)),
                // 值损坏：当作处理中（可重试）而非误放重复。
                None => Ok(IdempotencyBegin::InFlight),
            },
        }
    }

    async fn commit(&self, key: &str, record: &IdempotentRecord) -> Result<()> {
        let mut conn = self.connection().await?;
        // The WAL can already have accepted this message. Upgrading its durability
        // must not shorten the lifetime of that atomic receipt.
        let _: () = redis::Script::new(
            "local ttl = math.max(redis.call('TTL', KEYS[1]), tonumber(ARGV[2]))\n\
             return redis.call('SET', KEYS[1], ARGV[1], 'EX', ttl)",
        )
        .key(key)
        .arg(Self::encode(record))
        .arg(self.result_ttl_secs)
        .invoke_async(&mut conn)
        .await
        .map_err(|e| FlareError::system(e.to_string()))?;
        Ok(())
    }

    async fn rollback(&self, key: &str) -> Result<()> {
        let mut conn = self.connection().await?;
        // A lost EXEC reply is not proof that the write failed.
        let _: i64 = redis::Script::new(
            "if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) end return 0"
        )
            .key(key)
            .arg(PENDING_MARKER)
            .invoke_async(&mut conn)
            .await
            .map_err(|e| FlareError::system(e.to_string()))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// MIG-06：下限是与 flare-im outbox 门禁共用的承诺值，改它要两边一起改。默认值不低于
    /// 下限、占位 TTL 低于下限由模块级常量断言在普通构建时就检查。
    #[test]
    fn default_result_ttl_covers_the_longest_upstream_redelivery_span() {
        assert_eq!(MIN_IDEMPOTENCY_RESULT_TTL_SECS, 2_700);
    }

    #[test]
    fn encode_decode_roundtrip() {
        let rec = IdempotentRecord {
            server_id: "srv-123".into(),
            conversation_seq: 42,
            durability: SendAckDurability::TransientAccepted,
            fingerprint: String::new(),
        };
        let encoded = RedisIngestIdempotencyStore::encode(&rec);
        assert_eq!(encoded, "srv-123|42|1");
        assert_eq!(RedisIngestIdempotencyStore::decode(&encoded), Some(rec));
    }

    #[test]
    fn a_card_post_record_keeps_its_fingerprint() {
        let rec = IdempotentRecord {
            server_id: "srv-9".into(),
            conversation_seq: 3,
            durability: SendAckDurability::Persisted,
            fingerprint: "pcard2-abc".into(),
        };
        let encoded = RedisIngestIdempotencyStore::encode(&rec);
        assert_eq!(
            encoded,
            format!("srv-9|3|{}|pcard2-abc", SendAckDurability::Persisted as i32)
        );
        assert_eq!(RedisIngestIdempotencyStore::decode(&encoded), Some(rec));
        assert_eq!(RedisIngestIdempotencyStore::decode("srv-9|3|0|a|b"), None);
    }

    #[test]
    fn decode_old_record_defaults_to_persisted() {
        assert_eq!(
            RedisIngestIdempotencyStore::decode("srv-123|42"),
            Some(IdempotentRecord {
                server_id: "srv-123".into(),
                conversation_seq: 42,
                durability: SendAckDurability::Persisted,
                fingerprint: String::new(),
            })
        );
    }

    #[test]
    fn decode_rejects_malformed() {
        assert_eq!(RedisIngestIdempotencyStore::decode("PENDING"), None);
        assert_eq!(RedisIngestIdempotencyStore::decode("|5"), None);
        assert_eq!(RedisIngestIdempotencyStore::decode("srv|notnum"), None);
    }
}
