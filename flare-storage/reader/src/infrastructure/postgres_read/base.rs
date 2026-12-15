//! PostgreSQL 存储基础实现
//!
//! 提供共享的 PostgreSQL 存储功能和辅助方法

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Utc};
use flare_im_core_contracts::message::Message;
use flare_im_core_contracts::timestamp::datetime_to_timestamp;
use flare_im_core_protocol::common::{
    ContentVisibility, MessageContent, MessageRetentionLifecycle, MessageRetentionPolicy,
    MessageRetentionState,
};
use flare_im_server_runtime::error::{ErrorCode, Result};
use prost::Message as ProstMessage;
use serde_json::{Value, from_value};
use sqlx::{Pool, Postgres, Row};

use crate::domain::aggregate::{MessageWriteLedgerEntry, MessageWriteLedgerQuery};
use crate::infrastructure::adapters::message_cache_redis::RedisMessageCache;
use crate::infrastructure::mapping::DbResultExt;

/// Extra keys of a plugin card's shared layer (`message_plugin_states`): the values JSON text, the
/// version as a decimal string and the entity id. Only Core writes them.
pub const PLUGIN_SHARED_STATE_JSON_KEY: &str = "pluginSharedStateJson";
pub const PLUGIN_SHARED_STATE_VERSION_KEY: &str = "pluginSharedStateVersion";
pub const PLUGIN_SHARED_ENTITY_KEY: &str = "pluginSharedEntity";

/// The shared layer of one message, as its extra values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PluginSharedStateExtra {
    pub values_json: String,
    pub version: String,
    pub entity: String,
}

/// The `plugin_shared_state` column (`{"version", "valuesJson", "entity"}`) as extra values, when the
/// message has a stored shared state.
pub fn plugin_shared_state_extra(column: Option<&Value>) -> Option<PluginSharedStateExtra> {
    let column = column?;
    let version = column.get("version")?.as_u64().filter(|v| *v > 0)?;
    Some(PluginSharedStateExtra {
        values_json: column.get("valuesJson")?.as_str()?.to_owned(),
        version: version.to_string(),
        entity: column.get("entity")?.as_str()?.to_owned(),
    })
}

const RETENTION_ACTIVE: i32 = 2;
const LEGACY_BURN_STATUS_BURN_PENDING: i32 = 3;
const LEGACY_BURN_STATUS_BURNED: i32 = 4;
const LEGACY_BURN_STATUS_HARD_DELETED: i32 = 5;

#[derive(Clone)]
/// PostgreSQL 消息存储基础结构
pub struct PostgresBaseStorage {
    pub pool: Pool<Postgres>,
    pub cache: Option<std::sync::Arc<RedisMessageCache>>,
}

impl PostgresBaseStorage {
    /// 从已创建好的连接池和缓存构建存储实例（供 wire 使用，便于在 wire 中统一配置如 SQL 日志）
    pub async fn from_pool_and_cache(
        pool: Pool<Postgres>,
        cache: Option<std::sync::Arc<RedisMessageCache>>,
    ) -> Result<Self> {
        let storage = Self { pool, cache };
        // 不再包一层：校验里的数据库错误已按连接类与否分类，schema 不符是配置错误。
        storage.verify_schema().await?;
        Ok(storage)
    }

    /// 验证运行时 schema 与 `initial/schema.sql` 的当前契约一致。
    pub async fn verify_schema(&self) -> Result<()> {
        self.require_table("messages").await?;
        self.require_columns(
            "messages",
            &[
                "app_id",
                "server_id",
                "conversation_id",
                "client_msg_id",
                "sender_id",
                "sender_name",
                "sender_avatar",
                "channel_id",
                "source",
                "seq",
                "timestamp",
                "conversation_type",
                "message_type",
                "content",
                "status",
                "offline_push_info",
                "extra",
                "extensions",
                "created_at",
                "persisted_at",
                "delivered_at",
            ],
        )
        .await?;

        self.require_table("message_operation_history").await?;
        self.require_table("message_edit_history").await?;
        self.require_table("message_read_records").await?;

        self.require_table("message_visibility").await?;
        self.require_columns(
            "message_visibility",
            &[
                "app_id",
                "message_id",
                "user_id",
                "scope",
                "visibility_status",
                "changed_at",
            ],
        )
        .await?;

        self.require_table("message_reactions").await?;
        self.require_columns(
            "message_reactions",
            &[
                "app_id",
                "message_id",
                "emoji",
                "user_ids",
                "count",
                "last_updated",
            ],
        )
        .await?;

        self.require_table("message_plugin_states").await?;
        self.require_columns(
            "message_plugin_states",
            &[
                "app_id",
                "server_msg_id",
                "conversation_id",
                "plugin_id",
                "entity",
                "version",
                "values_json",
            ],
        )
        .await?;

        self.require_table("pinned_messages").await?;
        self.require_columns(
            "pinned_messages",
            &[
                "app_id",
                "message_id",
                "conversation_id",
                "pinned_by",
                "scope",
                "owner_user_id",
                "pinned_at",
                "expire_at",
                "reason",
            ],
        )
        .await?;

        Ok(())
    }

    async fn require_table(&self, table_name: &str) -> Result<()> {
        let exists: bool = sqlx::query_scalar(
            r#"
            SELECT EXISTS (
                SELECT FROM information_schema.tables
                WHERE table_schema = 'public'
                  AND table_name = $1
            )
            "#,
        )
        .bind(table_name)
        .fetch_one(&self.pool)
        .await
        .db_context("Failed to verify required PostgreSQL table")?;

        if !exists {
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::ConfigurationError,
                format!(
                    "PostgreSQL schema mismatch: required table `{table_name}` is missing; rebuild it with flare-core-initialize (initial/schema.sql)"
                )
            ));
        }
        Ok(())
    }

    async fn require_columns(&self, table_name: &str, columns: &[&str]) -> Result<()> {
        let expected: Vec<String> = columns.iter().map(|column| (*column).to_string()).collect();
        let actual: HashSet<String> = sqlx::query_scalar::<_, String>(
            r#"
            SELECT column_name
            FROM information_schema.columns
            WHERE table_schema = 'public'
              AND table_name = $1
              AND column_name = ANY($2)
            "#,
        )
        .bind(table_name)
        .bind(&expected)
        .fetch_all(&self.pool)
        .await
        .db_context("Failed to verify required PostgreSQL columns")?
        .into_iter()
        .collect();

        let missing: Vec<&str> = columns
            .iter()
            .copied()
            .filter(|column| !actual.contains(*column))
            .collect();
        if !missing.is_empty() {
            return Err(flare_im_server_runtime::flare_err!(
                ErrorCode::ConfigurationError,
                format!(
                    "PostgreSQL schema mismatch: table `{table_name}` missing columns [{}]; rebuild it with flare-core-initialize (initial/schema.sql)",
                    missing.join(", ")
                )
            ));
        }
        Ok(())
    }

    /// 健康检查：验证数据库连接和基本查询
    pub async fn health_check(&self) -> Result<()> {
        // 简单的查询测试连接
        let _: i64 = sqlx::query_scalar("SELECT 1")
            .fetch_one(&self.pool)
            .await
            .db_context("Health check failed: database connection error")?;

        // 检查连接池状态
        let pool_size = self.pool.size();
        let idle_connections = self.pool.num_idle();

        tracing::trace!(
            pool_size = pool_size,
            idle_connections = idle_connections,
            "Database connection pool status"
        );

        Ok(())
    }

    /// 查询消息写入账本。该账本由 Storage Writer 写入，Reader 只提供受限分页查询。
    pub async fn query_message_write_ledger(
        &self,
        query: MessageWriteLedgerQuery,
    ) -> Result<(Vec<MessageWriteLedgerEntry>, bool)> {
        let limit = query.limit.clamp(1, 500);
        let offset = query.offset.max(0);
        let fetch_limit = limit + 1;

        let mut builder = sqlx::QueryBuilder::<Postgres>::new(
            r#"
            SELECT
                app_id,
                server_id,
                conversation_id,
                seq,
                write_state,
                archive_persisted_at,
                storage_persisted_at,
                wal_cleaned_at,
                ack_published_at,
                failed_at,
                last_error,
                created_at,
                updated_at
            FROM message_write_ledger
            WHERE app_id =
            "#,
        );
        builder.push_bind(&query.app_id);

        if let Some(server_id) = query.server_id.as_deref() {
            builder.push(" AND server_id = ");
            builder.push_bind(server_id);
        }
        if let Some(conversation_id) = query.conversation_id.as_deref() {
            builder.push(" AND conversation_id = ");
            builder.push_bind(conversation_id);
        }
        if let Some(write_state) = query.write_state.as_deref() {
            builder.push(" AND write_state = ");
            builder.push_bind(write_state);
        }
        if query.failed_only {
            builder.push(" AND failed_at IS NOT NULL");
        }
        if let Some(updated_after) = query.updated_after {
            builder.push(" AND updated_at >= ");
            builder.push_bind(updated_after);
        }
        if let Some(updated_before) = query.updated_before {
            builder.push(" AND updated_at <= ");
            builder.push_bind(updated_before);
        }

        builder.push(" ORDER BY updated_at DESC, server_id DESC LIMIT ");
        builder.push_bind(fetch_limit);
        builder.push(" OFFSET ");
        builder.push_bind(offset);

        let rows = builder
            .build()
            .fetch_all(&self.pool)
            .await
            .db_context("Failed to query message write ledger")?;

        let has_more = rows.len() as i64 > limit;
        let entries = rows
            .into_iter()
            .take(limit as usize)
            .map(|row| {
                Ok(MessageWriteLedgerEntry {
                    app_id: row.try_get("app_id").db_context("row app_id")?,
                    server_id: row.try_get("server_id").db_context("row server_id")?,
                    conversation_id: row
                        .try_get("conversation_id")
                        .db_context("row conversation_id")?,
                    seq: row.try_get("seq").db_context("row seq")?,
                    write_state: row.try_get("write_state").db_context("row write_state")?,
                    archive_persisted_at: row
                        .try_get("archive_persisted_at")
                        .db_context("row archive_persisted_at")?,
                    storage_persisted_at: row
                        .try_get("storage_persisted_at")
                        .db_context("row storage_persisted_at")?,
                    wal_cleaned_at: row
                        .try_get("wal_cleaned_at")
                        .db_context("row wal_cleaned_at")?,
                    ack_published_at: row
                        .try_get("ack_published_at")
                        .db_context("row ack_published_at")?,
                    failed_at: row.try_get("failed_at").db_context("row failed_at")?,
                    last_error: row.try_get("last_error").db_context("row last_error")?,
                    created_at: row.try_get("created_at").db_context("row created_at")?,
                    updated_at: row.try_get("updated_at").db_context("row updated_at")?,
                })
            })
            .collect::<Result<Vec<_>>>()?;

        Ok((entries, has_more))
    }

    /// 从 init_v2 messages 行转换为 common/message.proto Message
    pub fn row_to_message(&self, row: &sqlx::postgres::PgRow) -> Result<Message> {
        let server_id: String = row.get("server_id");
        let conversation_id: String = row.get("conversation_id");
        let client_msg_id: Option<String> = row.get("client_msg_id");
        let sender_id: String = row.get("sender_id");
        let sender_name: Option<String> = row.get("sender_name");
        let sender_avatar: Option<String> = row.get("sender_avatar");
        let channel_id: Option<String> = row.get("channel_id");
        let thread_id: Option<String> = row.try_get("thread_id").ok().flatten();
        let source: i32 = row.get("source");
        let seq: i64 = row.get("seq");
        let timestamp: DateTime<Utc> = row.get("timestamp");
        let conversation_type: i32 = row.get("conversation_type");
        let message_type: i32 = row.get("message_type");
        let content: Option<Vec<u8>> = row.get("content");
        let status: i32 = row.get("status");
        let (retention_policy, retention_state) =
            decode_retention(row).db_context("Failed to decode message retention")?;
        let offline_push_info: Option<Value> = row.get("offline_push_info");
        let extra: Option<Value> = row.get("extra");
        let extensions: Option<Value> = row.get("extensions");
        let reactions_json: Option<Value> = row.try_get("reactions_json").ok();
        let plugin_shared_state: Option<Value> = row.try_get("plugin_shared_state").ok().flatten();
        let is_pinned: bool = row.try_get("is_pinned").unwrap_or(false);

        let reaction_states = flare_im_core_contracts::message::reaction_states_from_extra(
            extra.as_ref().unwrap_or(&Value::Null),
        );
        let mut extra_map = HashMap::new();
        if let Some(extra_value) = extra
            && let Ok(extra_obj) = from_value::<HashMap<String, Value>>(extra_value)
        {
            for (k, v) in extra_obj {
                let value = match v {
                    Value::String(text) => text,
                    other => other.to_string(),
                };
                extra_map.insert(k, value);
            }
        }
        extra_map.remove("serverReactions");
        if let Some(rx) = reactions_json
            && !rx.is_null()
        {
            let serialized = if let Some(s) = rx.as_str() {
                s.to_string()
            } else {
                rx.to_string()
            };
            extra_map.insert("reactionsJson".to_string(), serialized);
        }
        if is_pinned {
            extra_map.insert("pinned".to_string(), "true".to_string());
        }
        // 插件卡片的共享层（`message_plugin_states`）：拉历史时直接带着最新状态。两个键由服务端写，
        // 客户端按版本单调应用；发送方在 attributes 里伪造的同名键在这里被覆盖或去掉。
        for key in [
            PLUGIN_SHARED_STATE_JSON_KEY,
            PLUGIN_SHARED_STATE_VERSION_KEY,
            PLUGIN_SHARED_ENTITY_KEY,
        ] {
            extra_map.remove(key);
        }
        if let Some(shared) = plugin_shared_state_extra(plugin_shared_state.as_ref()) {
            extra_map.insert(PLUGIN_SHARED_STATE_JSON_KEY.to_string(), shared.values_json);
            extra_map.insert(PLUGIN_SHARED_STATE_VERSION_KEY.to_string(), shared.version);
            extra_map.insert(PLUGIN_SHARED_ENTITY_KEY.to_string(), shared.entity);
        }
        if extra_map.contains_key("__sync_skip") {
            extra_map.retain(|key, _| key == "__sync_skip");
        }

        let offline_push_proto = offline_push_info
            .as_ref()
            .and_then(offline_push_info_from_json);

        let extensions_map = extensions_from_json(extensions.as_ref());

        let retained = retention_policy.is_some();
        let content = content
            .filter(|_| !retained)
            .filter(|bytes| !bytes.is_empty())
            .and_then(|bytes| MessageContent::decode(bytes.as_slice()).ok());

        Ok(Message {
            server_id,
            conversation_id,
            client_msg_id: client_msg_id.unwrap_or_default(),
            sender_id,
            sender_name: sender_name.unwrap_or_default(),
            sender_avatar: sender_avatar.unwrap_or_default(),
            source,
            conversation_seq: seq as u64,
            timestamp: Some(datetime_to_timestamp(timestamp)),
            conversation_type,
            message_type,
            message_seq: None,
            channel_id: channel_id.unwrap_or_default(),
            thread_id,
            content,
            status,
            last_edit_seq: u64::try_from(row.try_get::<i64, _>("last_edit_seq")?)
                .unwrap_or_default(),
            reaction_states,
            retention_policy,
            retention_state,
            offline_push_info: offline_push_proto.filter(|_| !retained),
            extra: extra_map,
            extensions: extensions_map,
        })
    }
}

fn offline_push_info_from_json(
    v: &Value,
) -> Option<flare_im_core_protocol::common::OfflinePushInfo> {
    let o = v.as_object()?;
    Some(flare_im_core_protocol::common::OfflinePushInfo {
        title: o
            .get("title")
            .and_then(|t| t.as_str())
            .unwrap_or("")
            .to_string(),
        body: o
            .get("body")
            .and_then(|t| t.as_str())
            .unwrap_or("")
            .to_string(),
        sound: o
            .get("sound")
            .and_then(|t| t.as_str())
            .unwrap_or("")
            .to_string(),
        badge: o.get("badge").and_then(|b| b.as_bool()).unwrap_or(false),
        payload: o
            .get("payload")
            .and_then(|p| p.as_str())
            .unwrap_or("")
            .to_string(),
    })
}

/// 扩展字段：JSON 对象里的值是 base64；插件共享层只走 extra，不从这里读。
fn extensions_from_json(v: Option<&Value>) -> std::collections::HashMap<String, Vec<u8>> {
    v.and_then(|v| v.as_object())
        .map(|o| {
            o.iter()
                // The shared layer travels in extra only, written by Core.
                .filter(|(k, _)| {
                    ![
                        PLUGIN_SHARED_STATE_JSON_KEY,
                        PLUGIN_SHARED_STATE_VERSION_KEY,
                        PLUGIN_SHARED_ENTITY_KEY,
                    ]
                    .contains(&k.as_str())
                })
                .filter_map(|(k, v)| {
                    let s = v.as_str()?;
                    base64::Engine::decode(&base64::engine::general_purpose::STANDARD, s)
                        .ok()
                        .map(|bytes| (k.clone(), bytes))
                })
                .collect()
        })
        .unwrap_or_default()
}

fn decode_retention(
    row: &sqlx::postgres::PgRow,
) -> sqlx::Result<(
    Option<MessageRetentionPolicy>,
    Option<MessageRetentionState>,
)> {
    let enabled: bool = row.try_get("burn_enabled")?;
    let duration: Option<i64> = row.try_get("burn_after_read_seconds")?;
    let status = i32::from(row.try_get::<i16, _>("burn_status")?);
    let deadline: Option<i64> = row.try_get("burn_at")?;
    let policy = (enabled && status == RETENTION_ACTIVE).then(|| {
        let mut policy = flare_im_core_contracts::message::burn_after_read_policy(
            Some(duration.unwrap_or_default()),
            deadline,
        );
        policy.visibility_after_expiration = ContentVisibility::Purged.into();
        policy
    });
    let state = legacy_retention_state(
        status,
        row.try_get("first_read_at")?,
        deadline,
        row.try_get("burned_at")?,
    );
    Ok((policy, state))
}

fn legacy_retention_state(
    legacy_status: i32,
    first_read_at: Option<i64>,
    burn_at: Option<i64>,
    burned_at: Option<i64>,
) -> Option<MessageRetentionState> {
    let lifecycle = match legacy_status {
        RETENTION_ACTIVE
            if burn_at.is_some_and(|deadline| deadline > Utc::now().timestamp_millis()) =>
        {
            MessageRetentionLifecycle::Active
        }
        RETENTION_ACTIVE => MessageRetentionLifecycle::Expired,
        LEGACY_BURN_STATUS_BURN_PENDING => MessageRetentionLifecycle::Scheduled,
        LEGACY_BURN_STATUS_BURNED => MessageRetentionLifecycle::Expired,
        LEGACY_BURN_STATUS_HARD_DELETED => MessageRetentionLifecycle::Purged,
        _ => return None,
    };
    let content_visibility = match lifecycle {
        MessageRetentionLifecycle::Active => ContentVisibility::Hidden,
        MessageRetentionLifecycle::Expired if legacy_status == RETENTION_ACTIVE => {
            ContentVisibility::Purged
        }
        MessageRetentionLifecycle::Purged => ContentVisibility::Purged,
        MessageRetentionLifecycle::Expired => ContentVisibility::Redacted,
        _ => ContentVisibility::Available,
    };
    Some(MessageRetentionState {
        lifecycle: lifecycle as i32,
        content_visibility: content_visibility as i32,
        first_triggered_at: first_read_at,
        expire_at: burn_at,
        expired_at: if legacy_status == RETENTION_ACTIVE
            && lifecycle == MessageRetentionLifecycle::Expired
        {
            burn_at
        } else {
            burned_at
        },
        purged_at: if lifecycle == MessageRetentionLifecycle::Purged {
            burned_at
        } else {
            None
        },
        triggered_by_user_id: None,
    })
}

#[cfg(test)]
#[test]
fn retention_expired_history_has_no_reopen_visibility() {
    let state = legacy_retention_state(2, None, Some(1), None).unwrap();
    assert_eq!(state.lifecycle(), MessageRetentionLifecycle::Expired);
    assert_eq!(state.content_visibility(), ContentVisibility::Purged);
    assert_eq!(state.expired_at, Some(1));
    assert!(legacy_retention_state(0, None, None, None).is_none());
}

#[cfg(test)]
#[test]
fn retention_active_history_stays_hidden_until_an_authorized_open() {
    let state = legacy_retention_state(2, None, Some(i64::MAX), None).unwrap();
    assert_eq!(state.lifecycle(), MessageRetentionLifecycle::Active);
    assert_eq!(state.content_visibility(), ContentVisibility::Hidden);
    assert_eq!(state.expire_at, Some(i64::MAX));
}

#[cfg(test)]
mod plugin_shared_state_tests {
    use super::*;

    #[test]
    fn the_stored_shared_state_becomes_two_extra_values() {
        let column = serde_json::json!({
            "version": 4,
            "valuesJson": r#"{"counts":[1,2]}"#,
            "entity": "poll-1"
        });
        assert_eq!(
            plugin_shared_state_extra(Some(&column)),
            Some(PluginSharedStateExtra {
                values_json: r#"{"counts":[1,2]}"#.to_string(),
                version: "4".to_string(),
                entity: "poll-1".to_string(),
            })
        );
        assert_eq!(plugin_shared_state_extra(None), None);
        for broken in [
            serde_json::json!({"version": 0, "valuesJson": "{}", "entity": "e"}),
            serde_json::json!({"version": 4, "entity": "e"}),
            serde_json::json!({"valuesJson": "{}", "entity": "e"}),
            serde_json::json!({"version": 4, "valuesJson": "{}"}),
            serde_json::Value::Null,
        ] {
            assert_eq!(plugin_shared_state_extra(Some(&broken)), None, "{broken}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::postgres::PgPoolOptions;

    /// 连一个不监听的回环端口：取连接立即失败，模拟数据库不可达（不需要真库）。
    fn unreachable_storage() -> PostgresBaseStorage {
        let pool = PgPoolOptions::new()
            .acquire_timeout(std::time::Duration::from_millis(500))
            .connect_lazy("postgres://reader@127.0.0.1:1/flare")
            .unwrap();
        PostgresBaseStorage { pool, cache: None }
    }

    /// 健康检查、启动时的 schema 校验与建存储时连不上数据库，是分好类的「暂不可用」，不是
    /// 带原文的系统错误；修复前这几处 `.context()` 一律包成 `FlareError::System`（无错误码，
    /// 文本里带着数据库报文）。
    #[tokio::test]
    async fn an_unreachable_database_is_unavailable_outside_queries_too() {
        let storage = unreachable_storage();
        let health = storage.health_check().await.unwrap_err();
        assert_eq!(
            health.code(),
            Some(ErrorCode::ServiceUnavailable),
            "{health}"
        );
        let schema = storage.verify_schema().await.unwrap_err();
        assert_eq!(
            schema.code(),
            Some(ErrorCode::ServiceUnavailable),
            "{schema}"
        );
        let pool = unreachable_storage().pool;
        let Err(built) = PostgresBaseStorage::from_pool_and_cache(pool, None).await else {
            panic!("an unreachable database cannot pass the schema check");
        };
        assert_eq!(built.code(), Some(ErrorCode::ServiceUnavailable), "{built}");
        for error in [&health, &schema, &built] {
            assert!(!error.to_string().contains("127.0.0.1"), "{error}");
        }
    }
}
