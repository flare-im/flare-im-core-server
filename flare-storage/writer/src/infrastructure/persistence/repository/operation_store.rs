use base64::Engine;
use chrono::Utc;
use flare_im_server_runtime::error::Result;
use flare_proto::common::{Event, EventType, MessageStatus};
use prost::Message as ProstMessage;
use serde_json::{Value, json};
use sqlx::{Pool, Postgres, Row};

const MESSAGE_PIN_SCOPE_SELF: i32 = 1;

/// FSM 状态名 → `messages.status`（proto `MessageStatus` 的枚举值）。
///
/// 取值一律从 proto 枚举现算，不写字面量：这张表原先把 RECALLED 映射成 6，
/// 而 6 是 DELETED、5 才是 RECALLED；读写两侧用的是同一套错值，服务端内部
/// 自洽，于是没人发现。暴露它的是客户端——SDK 按 `status == RECALLED` 判
/// `is_recalled`，从服务端全量同步时读到 6 判定为 false，撤回过的消息会带着
/// 原文重新显示（换设备、重装、清缓存后必现）。
///
/// 硬删与软删都落 DELETED：proto 只有一个 DELETED，删除的作用域由
/// MessageDeleteEvent 承载。软删实际走 `update_message_visibility`，压根不改
/// 这一列，"DELETED_SOFT" 只是保持映射完整。
fn fsm_state_to_status_int(fsm_state: &str) -> i32 {
    let status = match fsm_state.to_uppercase().as_str() {
        "CREATED" | "INIT" => MessageStatus::Created,
        "SENT" | "EDITED" | "DELIVERED" | "READ" => MessageStatus::Sent,
        "FAILED" => MessageStatus::Failed,
        "RECALLED" => MessageStatus::Recalled,
        "DELETED_HARD" | "DELETED_SOFT" => MessageStatus::Deleted,
        _ => MessageStatus::Sent,
    };
    status as i32
}

/// init_v2: message_visibility.visibility_status 为 INT（0=VISIBLE, 1=HIDDEN, 2=DELETED）
fn visibility_status_to_int(s: &str) -> i32 {
    match s.to_uppercase().as_str() {
        "HIDDEN" => 1,
        "DELETED" => 2,
        _ => 0,
    }
}

/// init_v2: marked_messages.mark_type 为 INT（1=IMPORTANT, 2=TODO, 3=DONE, 4=CUSTOM）
fn mark_type_to_int(s: &str) -> i32 {
    match s.to_uppercase().as_str() {
        "IMPORTANT" => 1,
        "TODO" => 2,
        "DONE" => 3,
        "CUSTOM" => 4,
        _ => 1,
    }
}

/// 一次表态变更对 `message_reactions` 一行的结果。
#[derive(Debug, Clone, PartialEq, Eq)]
enum ReactionChange {
    /// 不改这一行：重复的表态，或该用户没有表态过的移除（重投、乱序或从未表态）。
    Unchanged,
    /// 写回新的用户列表与计数。
    Update { user_ids: Vec<String>, count: i32 },
    /// 计数到 0：删掉这一行（与原先的语义相同）。
    Delete,
}

/// 表态变更，加与移除都幂等：加只在该用户还没表态时计入；移除只在该用户确实表态过时才减。
/// 以前移除分支总是 `count.max(0) - 1`：事件流写失败后的重投、或从未表态的用户的移除，会减掉
/// 别人的计数，计数到 0 时把别人的表态整行删掉。
///
/// 移除后的计数不低于剩下的用户数：被旧逻辑多减过的行（计数小于用户数）不会因为一次合法的移除
/// 而删掉其他用户的表态。
fn apply_reaction_change(
    mut user_ids: Vec<String>,
    count: i32,
    user_id: &str,
    add: bool,
) -> ReactionChange {
    let reacted = user_ids.iter().any(|id| id == user_id);
    if add {
        if reacted {
            return ReactionChange::Unchanged;
        }
        user_ids.push(user_id.to_string());
        return ReactionChange::Update {
            user_ids,
            count: count.max(0) + 1,
        };
    }
    if !reacted {
        return ReactionChange::Unchanged;
    }
    user_ids.retain(|id| id != user_id);
    let remaining = i32::try_from(user_ids.len()).unwrap_or(i32::MAX);
    let count = (count.max(0) - 1).max(remaining);
    if count > 0 {
        ReactionChange::Update { user_ids, count }
    } else {
        ReactionChange::Delete
    }
}

/// `message_operation_history.operation_type`：proto `flare.common.v1.EventType` 的取值名
/// （`Event.type` 是 proto 取值，见 `convert::event_to_proto`）。
///
/// Reader `event_type_from_operation_type` 按同一组名字解回（两侧的往返由
/// `tests/event_codec_contract.rs` 钉住）。以前这里只列 9 种，阅后即焚三类等记成
/// `EVENT_TYPE_UNSPECIFIED`，分不出来；认不出的取值仍记 `EVENT_TYPE_UNSPECIFIED`。
pub fn operation_type_name(event_type: i32) -> &'static str {
    EventType::try_from(event_type)
        .unwrap_or(EventType::Unspecified)
        .as_str_name()
}

pub struct OperationStore {
    pool: Pool<Postgres>,
}

impl OperationStore {
    pub fn new(pool: Pool<Postgres>) -> Self {
        Self { pool }
    }

    /// init_v2: messages.status 为 INT（MessageStatus 枚举值）
    pub async fn update_message_fsm_state(
        &self,
        tenant_id: &str,
        message_id: &str,
        fsm_state: &str,
        _recall_reason: Option<&str>,
    ) -> Result<()> {
        let status_int = fsm_state_to_status_int(fsm_state);
        // 空 id 一律不落库:撤回/删除事件里 server_msg_id 为空(钩子拒发、本地失败的消息)时,
        // 原来的 `client_msg_id = ''` 会命中所有 client_msg_id 为空串的历史行——线上一条 UPDATE
        // 重写了整个压测分块(百万行),几十条并发把磁盘吃掉 24G。
        if message_id.trim().is_empty() {
            tracing::warn!(
                tenant_id,
                fsm_state,
                "message status update skipped: empty message id"
            );
            return Ok(());
        }
        // 先按 server_id 走 (tenant_id, server_id) 索引;`OR client_msg_id` 会让计划退化成全表扫,
        // 只有 server_id 没命中时才用 client_msg_id 兜底(这条没有可用索引,是慢路径,但此前每次都慢)。
        let by_server = sqlx::query(
            r#"
            UPDATE messages SET status = $1
            WHERE tenant_id = $2 AND server_id = $3
            "#,
        )
        .bind(status_int)
        .bind(tenant_id)
        .bind(message_id)
        .execute(&self.pool)
        .await?;
        if by_server.rows_affected() == 0 {
            tracing::warn!(
                tenant_id,
                message_id,
                fsm_state,
                "message status update: no row by server_id, falling back to client_msg_id"
            );
            sqlx::query(
                r#"
                UPDATE messages SET status = $1
                WHERE tenant_id = $2 AND client_msg_id = $3 AND client_msg_id <> ''
                "#,
            )
            .bind(status_int)
            .bind(tenant_id)
            .bind(message_id)
            .execute(&self.pool)
            .await?;
        }
        if status_int == MessageStatus::Recalled as i32 {
            // 撤回的插件卡片不再接收共享状态，针对它的插件调用也被拒绝（Capability 读这一列）。
            // 同一条语句给插件写生命周期通知（outbox，initial/schema.sql）：撤回与通知一起提交，
            // Capability 之后至少一次调用插件的 entityLifecycle.unbound（reason recalled），插件取消
            // 投票、退回红包。走 (tenant_id, server_msg_id) 索引；不是插件卡片的消息命中零行，
            // 重复的撤回事件不再命中（recalled_at 已写），通知也只有一条。
            sqlx::query(
                r#"
                WITH recalled AS (
                    UPDATE plugin_entity_bindings SET recalled_at = CURRENT_TIMESTAMP
                    WHERE tenant_id = $1 AND server_msg_id = $2 AND recalled_at IS NULL
                    RETURNING tenant_id, plugin_id, contribution_id, entity, server_msg_id
                )
                INSERT INTO plugin_entity_lifecycle_outbox (
                    tenant_id, plugin_id, contribution_id, entity, reason, server_msg_id
                )
                SELECT tenant_id, plugin_id, contribution_id, entity, 'recalled', server_msg_id
                FROM recalled
                ON CONFLICT (tenant_id, plugin_id, entity, reason) DO NOTHING
                "#,
            )
            .bind(tenant_id)
            .bind(message_id)
            .execute(&self.pool)
            .await?;
        }
        Ok(())
    }

    /// init_v2: messages 仅更新 content、extra；extra 内编辑元数据为 camelCase（`currentEditVersion` 等）
    #[allow(clippy::too_many_arguments)]
    pub async fn update_message_content(
        &self,
        tenant_id: &str,
        message_id: &str,
        new_content: &[u8],
        event_seq: u64,
        editor_id: &str,
        reason: Option<&str>,
        content_text_for_extra: Option<&str>,
    ) -> Result<()> {
        let event_seq = i64::try_from(event_seq)
            .ok()
            .filter(|seq| *seq > 0)
            .ok_or_else(|| {
                flare_im_server_runtime::flare_err!(
                    flare_im_server_runtime::error::ErrorCode::InvalidParameter,
                    "edit event requires a positive signed 64-bit sequence"
                )
            })?;
        let mut tx = self.pool.begin().await?;

        let row = sqlx::query(
            r#"
            SELECT extra, server_id, conversation_id FROM messages
            WHERE tenant_id = $2 AND server_id = $1 FOR UPDATE
            "#,
        )
        .bind(message_id)
        .bind(tenant_id)
        .fetch_optional(&mut *tx)
        .await?;

        let (mut extra, real_server_id) = match row {
            Some(r) => {
                let extra = r.get::<Value, _>("extra");
                let recorded_seq = extra
                    .get("serverEdit")
                    .and_then(|edit| edit.get("eventSeq"))
                    .and_then(Value::as_i64)
                    .unwrap_or(0);
                let historical_seq = sqlx::query_scalar::<_, i64>("SELECT COALESCE(MAX(seq), 0) FROM message_operation_history WHERE tenant_id=$1 AND conversation_id=$2 AND message_id=$3 AND operation_type='EVENT_MESSAGE_EDIT'")
                    .bind(tenant_id).bind(r.get::<String, _>("conversation_id")).bind(message_id).fetch_one(&mut *tx).await?;
                let last_edit_seq = recorded_seq.max(historical_seq);
                if event_seq <= last_edit_seq {
                    return Ok(());
                }
                (extra, r.get::<String, _>("server_id"))
            }
            None => {
                tx.rollback().await?;
                return Err(flare_im_server_runtime::error::FlareError::system(format!(
                    "Message not found: {} (tenant_id: {}).",
                    message_id, tenant_id
                )));
            }
        };

        if !extra.is_object() {
            extra = Value::Object(serde_json::Map::new());
        }

        let final_edit_version = next_edit_version(&mut tx, tenant_id, &real_server_id).await?;

        mark_edited(
            &mut extra,
            event_seq,
            content_text_for_extra,
            final_edit_version,
        );

        sqlx::query(
            r#"
            UPDATE messages SET content = $1, extra = $2
            WHERE server_id = $3 AND tenant_id = $4
            "#,
        )
        .bind(new_content)
        .bind(&extra)
        .bind(&real_server_id)
        .bind(tenant_id)
        .execute(&mut *tx)
        .await?;

        sqlx::query(
            r#"
            INSERT INTO message_edit_history (tenant_id, message_id, edit_version, content, editor_id, reason, show_edited_mark)
            VALUES ($1, $2, $3, $4, $5, $6, $7)
            ON CONFLICT (tenant_id, message_id, edit_version) DO NOTHING
            "#,
        )
        .bind(tenant_id)
        .bind(&real_server_id)
        .bind(final_edit_version)
        .bind(new_content)
        .bind(editor_id)
        .bind(reason)
        .bind(true)
        .execute(&mut *tx)
        .await?;

        tx.commit().await?;
        Ok(())
    }

    /// init_v2: message_visibility.visibility_status 为 INT（0=VISIBLE, 1=HIDDEN, 2=DELETED）
    pub async fn update_message_visibility(
        &self,
        tenant_id: &str,
        message_id: &str,
        user_id: &str,
        scope: i32,
        visibility_status: &str,
    ) -> Result<()> {
        let status_int = visibility_status_to_int(visibility_status);
        sqlx::query(
            r#"
            INSERT INTO message_visibility (tenant_id, message_id, user_id, scope, visibility_status, changed_at)
            VALUES ($1, $2, $3, $4, $5, CURRENT_TIMESTAMP)
            ON CONFLICT (tenant_id, message_id, user_id, scope)
            DO UPDATE SET visibility_status = EXCLUDED.visibility_status, changed_at = EXCLUDED.changed_at
            "#,
        )
        .bind(tenant_id)
        .bind(message_id)
        .bind(user_id)
        .bind(scope)
        .bind(status_int)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn record_message_read(
        &self,
        tenant_id: &str,
        message_id: &str,
        user_id: &str,
    ) -> Result<()> {
        sqlx::query(
            r#"
            INSERT INTO message_read_records (tenant_id, message_id, user_id, read_at)
            VALUES ($1, $2, $3, CURRENT_TIMESTAMP)
            ON CONFLICT (tenant_id, message_id, user_id) DO UPDATE SET read_at = EXCLUDED.read_at
            "#,
        )
        .bind(tenant_id)
        .bind(message_id)
        .bind(user_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn upsert_message_reaction(
        &self,
        tenant_id: &str,
        message_id: &str,
        emoji: &str,
        user_id: &str,
        add: bool,
        event_seq: u64,
    ) -> Result<()> {
        if event_seq == 0 || event_seq > i64::MAX as u64 {
            return Err(flare_im_server_runtime::flare_err!(
                flare_im_server_runtime::error::ErrorCode::InvalidParameter,
                "reaction requires a positive signed 64-bit sequence"
            ));
        }
        let mut tx = self.pool.begin().await?;
        // The message lock also serializes first reactions, when no reaction row exists yet.
        let row = sqlx::query(
            "SELECT extra FROM messages WHERE tenant_id=$1 AND server_id=$2 FOR UPDATE",
        )
        .bind(tenant_id)
        .bind(message_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| {
            flare_im_server_runtime::flare_err!(
                flare_im_server_runtime::error::ErrorCode::DatabaseError,
                "reaction target has not been archived"
            )
        })?;
        let mut extra = row
            .get::<Option<Value>, _>("extra")
            .unwrap_or_else(|| json!({}));
        let mut states = flare_im_core_contracts::message::reaction_states_from_extra(&extra);
        if states.iter().any(|state| {
            state.user_id == user_id && state.emoji == emoji && state.event_seq >= event_seq
        }) {
            return Ok(());
        }
        states.retain(|state| state.user_id != user_id || state.emoji != emoji);
        states.push(flare_proto::common::MessageReactionState {
            user_id: user_id.into(),
            emoji: emoji.into(),
            event_seq,
            active: add,
        });

        // FOR UPDATE：同一表情的两次变更（含同一事件的并发重投）串行，后一次看到前一次的结果，
        // 不会各自从同一个旧值算起、重复减计数。
        let reaction_row = sqlx::query(
            r#"SELECT user_ids, count FROM message_reactions WHERE tenant_id = $1 AND message_id = $2 AND emoji = $3 FOR UPDATE"#,
        )
        .bind(tenant_id)
        .bind(message_id)
        .bind(emoji)
        .fetch_optional(&mut *tx)
        .await?;

        if let Some(row) = reaction_row {
            let user_ids: Vec<String> = row.get("user_ids");
            let count: i32 = row.get("count");

            match apply_reaction_change(user_ids, count, user_id, add) {
                ReactionChange::Unchanged => {}
                ReactionChange::Update { user_ids, count } => {
                    sqlx::query(
                        r#"UPDATE message_reactions SET user_ids = $1, count = $2, last_updated = CURRENT_TIMESTAMP WHERE message_id = $3 AND emoji = $4 AND tenant_id = $5"#,
                    )
                    .bind(&user_ids)
                    .bind(count)
                    .bind(message_id)
                    .bind(emoji)
                    .bind(tenant_id)
                    .execute(&mut *tx)
                    .await?;
                }
                ReactionChange::Delete => {
                    sqlx::query(r#"DELETE FROM message_reactions WHERE message_id = $1 AND emoji = $2 AND tenant_id = $3"#)
                        .bind(message_id)
                        .bind(emoji)
                        .bind(tenant_id)
                        .execute(&mut *tx)
                        .await?;
                }
            }
        } else if add {
            sqlx::query(
                r#"INSERT INTO message_reactions (tenant_id, message_id, emoji, user_ids, count, last_updated) VALUES ($1, $2, $3, $4, 1, CURRENT_TIMESTAMP)"#,
            )
            .bind(tenant_id)
            .bind(message_id)
            .bind(emoji)
            .bind(vec![user_id.to_string()])
            .execute(&mut *tx)
            .await?;
        }

        if !extra.is_object() {
            extra = json!({});
        }
        extra["serverReactions"] = Value::Array(states.iter().map(|state| json!({"userId": state.user_id, "emoji": state.emoji, "eventSeq": state.event_seq, "active": state.active})).collect());
        sqlx::query("UPDATE messages SET extra=$3 WHERE tenant_id=$1 AND server_id=$2")
            .bind(tenant_id)
            .bind(message_id)
            .bind(extra)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    /// `message_plugin_states` 的单调写：只在 `plugin_entity_bindings` 里有这条消息、这个插件实体、
    /// 这个会话、且未撤回的绑定时写；已有行只被更高版本覆盖（同一实体）。
    pub async fn upsert_message_plugin_state(
        &self,
        tenant_id: &str,
        conversation_id: &str,
        state: &crate::domain::model::PluginStatePayload,
    ) -> Result<crate::domain::repository::PluginStateWrite> {
        use crate::domain::repository::PluginStateWrite;
        let version = i64::try_from(state.version)
            .ok()
            .filter(|version| *version > 0)
            .ok_or_else(|| {
                flare_im_server_runtime::error::FlareError::system(
                    "plugin state version out of range".to_string(),
                )
            })?;
        let applied: Option<i64> = sqlx::query_scalar(
            r#"
            INSERT INTO message_plugin_states (
                tenant_id, server_msg_id, conversation_id, plugin_id, entity, version, values_json, updated_at
            )
            SELECT $1, $2, $3, $4, $5, $6, $7, CURRENT_TIMESTAMP
            WHERE EXISTS (
                SELECT 1 FROM plugin_entity_bindings b
                WHERE b.tenant_id = $1 AND b.plugin_id = $4 AND b.entity = $5
                  AND b.server_msg_id = $2 AND b.conversation_id = $3
                  AND b.recalled_at IS NULL
            )
            ON CONFLICT (tenant_id, server_msg_id) DO UPDATE
            SET version = EXCLUDED.version,
                values_json = EXCLUDED.values_json,
                updated_at = EXCLUDED.updated_at
            WHERE message_plugin_states.version < EXCLUDED.version
              AND message_plugin_states.plugin_id = EXCLUDED.plugin_id
              AND message_plugin_states.entity = EXCLUDED.entity
            RETURNING version
            "#,
        )
        .bind(tenant_id)
        .bind(&state.server_msg_id)
        .bind(conversation_id)
        .bind(&state.plugin_id)
        .bind(&state.entity)
        .bind(version)
        .bind(&state.values_json)
        .fetch_optional(&self.pool)
        .await?;
        if applied.is_some() {
            return Ok(PluginStateWrite::Applied);
        }
        let bound: bool = sqlx::query_scalar(
            r#"
            SELECT EXISTS (
                SELECT 1 FROM plugin_entity_bindings b
                WHERE b.tenant_id = $1 AND b.plugin_id = $3 AND b.entity = $4
                  AND b.server_msg_id = $2 AND b.conversation_id = $5
                  AND b.recalled_at IS NULL
            )
            "#,
        )
        .bind(tenant_id)
        .bind(&state.server_msg_id)
        .bind(&state.plugin_id)
        .bind(&state.entity)
        .bind(conversation_id)
        .fetch_one(&self.pool)
        .await?;
        Ok(if bound {
            PluginStateWrite::Unchanged
        } else {
            PluginStateWrite::Unbound
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn pin_message(
        &self,
        tenant_id: &str,
        message_id: &str,
        conversation_id: &str,
        user_id: &str,
        scope: i32,
        pin: bool,
        expire_at: Option<chrono::DateTime<chrono::Utc>>,
        reason: Option<&str>,
    ) -> Result<()> {
        let owner_user_id = if scope == MESSAGE_PIN_SCOPE_SELF {
            user_id
        } else {
            ""
        };
        if pin {
            sqlx::query(
                r#"
                INSERT INTO pinned_messages (tenant_id, message_id, conversation_id, pinned_by, scope, owner_user_id, pinned_at, expire_at, reason)
                VALUES ($1, $2, $3, $4, $5, $6, CURRENT_TIMESTAMP, $7, $8)
                ON CONFLICT (tenant_id, conversation_id, message_id, scope, owner_user_id)
                DO UPDATE SET pinned_by = EXCLUDED.pinned_by, pinned_at = EXCLUDED.pinned_at, expire_at = EXCLUDED.expire_at, reason = EXCLUDED.reason
                "#,
            )
            .bind(tenant_id)
            .bind(message_id)
            .bind(conversation_id)
            .bind(user_id)
            .bind(scope)
            .bind(owner_user_id)
            .bind(expire_at)
            .bind(reason)
            .execute(&self.pool)
            .await?;
        } else {
            sqlx::query(r#"DELETE FROM pinned_messages WHERE tenant_id = $1 AND message_id = $2 AND conversation_id = $3 AND scope = $4 AND owner_user_id = $5"#)
                .bind(tenant_id)
                .bind(message_id)
                .bind(conversation_id)
                .bind(scope)
                .bind(owner_user_id)
                .execute(&self.pool)
                .await?;
        }
        Ok(())
    }

    /// init_v2: marked_messages.mark_type 为 INT（1=IMPORTANT, 2=TODO, 3=DONE, 4=CUSTOM）
    #[allow(clippy::too_many_arguments)]
    pub async fn mark_message(
        &self,
        tenant_id: &str,
        message_id: &str,
        conversation_id: &str,
        user_id: &str,
        mark_type: &str,
        color: Option<&str>,
        add: bool,
    ) -> Result<()> {
        let mark_type_int = mark_type_to_int(mark_type);
        if add {
            sqlx::query(
                r#"
                INSERT INTO marked_messages (tenant_id, message_id, user_id, conversation_id, mark_type, color, marked_at)
                VALUES ($1, $2, $3, $4, $5, $6, CURRENT_TIMESTAMP)
                ON CONFLICT (tenant_id, message_id, user_id, mark_type)
                DO UPDATE SET color = EXCLUDED.color, marked_at = EXCLUDED.marked_at
                "#,
            )
            .bind(tenant_id)
            .bind(message_id)
            .bind(user_id)
            .bind(conversation_id)
            .bind(mark_type_int)
            .bind(color)
            .execute(&self.pool)
            .await?;
        } else {
            sqlx::query(r#"DELETE FROM marked_messages WHERE tenant_id = $1 AND message_id = $2 AND user_id = $3 AND mark_type = $4"#)
                .bind(tenant_id)
                .bind(message_id)
                .bind(user_id)
                .bind(mark_type_int)
                .execute(&self.pool)
                .await?;
        }
        Ok(())
    }

    /// 追加事件到操作历史。operator_id 由领域侧从 metadata 注入传入（proto Event 无此字段）。
    ///
    /// 幂等：一行的自然身份是（租户，会话，seq，消息）——操作事件在事件流里以（租户，会话，seq）为键，
    /// 已读回执一个事件对应多条消息。各 handler 先记操作历史、再写事件流，写事件流失败后的重投会再走到
    /// 这里，唯一索引 `idx_message_operation_history_event_identity`（initial/schema.sql）让重复的一行不再写入。
    /// 没有会话 ID 的事件不落事件流，也没有身份可判重，两列记 NULL（与迁移前的存量行一样不受约束）。
    pub async fn append_event(
        &self,
        tenant_id: &str,
        message_id: &str,
        event: &Event,
        operator_id: &str,
    ) -> Result<()> {
        let ts = if event.created_at > 0 {
            chrono::DateTime::<Utc>::from_timestamp_millis(event.created_at)
                .unwrap_or_else(Utc::now)
        } else {
            Utc::now()
        };
        let mut buf = Vec::new();
        event.encode(&mut buf)?;
        let encoded = base64::engine::general_purpose::STANDARD.encode(&buf);
        let operation_data_json = json!({ "event_base64": encoded });
        let (conversation_id, seq) = operation_history_identity(event);

        let inserted = sqlx::query(
            r#"
            INSERT INTO message_operation_history (
                tenant_id, message_id, operation_type, operator_id, target_user_id,
                operation_data, timestamp, metadata, conversation_id, seq
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
            ON CONFLICT (tenant_id, conversation_id, seq, message_id) WHERE seq IS NOT NULL
            DO NOTHING
            "#,
        )
        .bind(tenant_id)
        .bind(message_id)
        .bind(operation_type_name(event.r#type))
        .bind(operator_id)
        .bind("")
        .bind(operation_data_json)
        .bind(ts)
        .bind(Value::Object(serde_json::Map::new()))
        .bind(conversation_id)
        .bind(seq)
        .execute(&self.pool)
        .await?;

        if inserted.rows_affected() == 0 {
            tracing::debug!(
                tenant_id,
                message_id,
                conversation_id = conversation_id.unwrap_or_default(),
                seq = seq.unwrap_or_default(),
                "operation history row already recorded (redelivery); skipped"
            );
        }

        Ok(())
    }
}

/// 操作历史一行的（会话，seq）：与事件流同一个键（`event_stream::event_to_insert_row`）。
/// 没有会话 ID 的事件不落事件流，这里也不给身份。
fn operation_history_identity(event: &Event) -> (Option<&str>, Option<i64>) {
    if event.conversation_id.is_empty() {
        (None, None)
    } else {
        (
            Some(event.conversation_id.as_str()),
            Some(event.conversation_seq as i64),
        )
    }
}

async fn next_edit_version(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    tenant_id: &str,
    real_server_id: &str,
) -> Result<i32> {
    let next_version_row = sqlx::query_scalar::<_, i32>(
        r#"
        SELECT COALESCE(MAX(edit_version), 0) + 1 FROM message_edit_history
        WHERE tenant_id = $1 AND message_id = $2
        "#,
    )
    .bind(tenant_id)
    .bind(real_server_id)
    .fetch_optional(&mut **tx)
    .await?;
    // 版本号完全由本表权威推导：调用方曾传入的 edit_version 恒为 0（发布端无法在
    // 异步扇出下同步分配），只作下限从无实际作用，已随 proto 死字段一并移除。
    let final_edit_version = next_version_row.unwrap_or(1).max(1);
    Ok(final_edit_version)
}

/// 写入编辑元数据：同步下行时 SDK 靠 extra 识别「已编辑」。
fn mark_edited(
    extra: &mut Value,
    event_seq: i64,
    content_text_for_extra: Option<&str>,
    final_edit_version: i32,
) {
    if let Value::Object(map) = extra {
        // Attributes on ingress are strings; only the server can write this typed object.
        map.insert(
            "serverEdit".into(),
            serde_json::json!({"eventSeq": event_seq}),
        );
        if let Some(text) = content_text_for_extra {
            map.insert("contentText".to_string(), Value::String(text.to_string()));
        }
        // 与编排/Reader 约定一致：同步下行时 SDK 用 extra 识别「已编辑」（proto 无独立 EDITED 状态位）
        map.insert(
            "messageFsmState".to_string(),
            Value::String("EDITED".to_string()),
        );
        map.insert(
            "currentEditVersion".to_string(),
            Value::String(final_edit_version.to_string()),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn users(ids: &[&str]) -> Vec<String> {
        ids.iter().map(ToString::to_string).collect()
    }

    /// 移除幂等（W14-R (c)）：只有该用户确实表态过才减；重复移除（事件流写失败后的重投）与从未表态
    /// 的移除不改计数，不会减掉别人的计数或删掉别人的表态。修复前移除分支总是 `count.max(0) - 1`。
    #[test]
    fn removing_a_reaction_only_counts_a_user_who_reacted() {
        // 正常移除：减一，剩下的用户不变。
        assert_eq!(
            apply_reaction_change(users(&["u1", "u2"]), 2, "u1", false),
            ReactionChange::Update {
                user_ids: users(&["u2"]),
                count: 1
            }
        );
        // 同一移除的重投：u1 已不在，不改。
        assert_eq!(
            apply_reaction_change(users(&["u2"]), 1, "u1", false),
            ReactionChange::Unchanged
        );
        // 从未表态的用户移除：不改（修复前会把 u2 的这一行删掉）。
        assert_eq!(
            apply_reaction_change(users(&["u2"]), 1, "u3", false),
            ReactionChange::Unchanged
        );
        // 最后一个用户移除：计数到 0，删掉这一行（原有语义）。
        assert_eq!(
            apply_reaction_change(users(&["u2"]), 1, "u2", false),
            ReactionChange::Delete
        );
        // 旧逻辑多减过的行（计数小于用户数）：一次合法移除不删掉其他用户的表态。
        assert_eq!(
            apply_reaction_change(users(&["u1", "u2", "u3"]), 1, "u1", false),
            ReactionChange::Update {
                user_ids: users(&["u2", "u3"]),
                count: 2
            }
        );
    }

    /// 加表态同样幂等：重复的加不改；新用户加一。
    #[test]
    fn adding_a_reaction_is_idempotent() {
        assert_eq!(
            apply_reaction_change(users(&["u1"]), 1, "u1", true),
            ReactionChange::Unchanged
        );
        assert_eq!(
            apply_reaction_change(users(&["u1"]), 1, "u2", true),
            ReactionChange::Update {
                user_ids: users(&["u1", "u2"]),
                count: 2
            }
        );
    }

    /// 撤回必须落 RECALLED，不能落 DELETED。
    ///
    /// 这两个值只差 1，而且读写两侧一起写错时服务端完全自洽——只有从服务端
    /// 全量同步的客户端会把撤回过的消息当成正常消息重新显示出来。断言写死
    /// 期望值（而不是同样用枚举现算），否则枚举变了这条测试会跟着变，等于没测。
    #[test]
    fn recall_maps_to_recalled_not_deleted() {
        assert_eq!(fsm_state_to_status_int("RECALLED"), 5);
        assert_ne!(
            fsm_state_to_status_int("RECALLED"),
            fsm_state_to_status_int("DELETED_HARD"),
            "撤回与删除必须是可区分的两个状态"
        );
    }

    #[test]
    fn delete_maps_to_deleted_within_the_proto_enum() {
        // proto MessageStatus 只有一个 DELETED=6，没有 7/8；
        // 硬删软删的区别由 MessageDeleteEvent 承载，不靠 status 编码。
        assert_eq!(fsm_state_to_status_int("DELETED_HARD"), 6);
        assert_eq!(fsm_state_to_status_int("DELETED_SOFT"), 6);
    }

    #[test]
    fn failed_is_not_collapsed_into_sent() {
        assert_eq!(fsm_state_to_status_int("FAILED"), 4);
        assert_eq!(fsm_state_to_status_int("SENT"), 2);
    }

    #[test]
    fn every_mapped_state_stays_inside_the_proto_enum() {
        // 越界值（此前的 7、8）会让按 proto 解码 status 的一侧拿到未知变体。
        let valid = [
            MessageStatus::Created as i32,
            MessageStatus::Sent as i32,
            MessageStatus::Persisted as i32,
            MessageStatus::Failed as i32,
            MessageStatus::Recalled as i32,
            MessageStatus::Deleted as i32,
        ];
        for state in [
            "CREATED",
            "INIT",
            "SENT",
            "EDITED",
            "DELIVERED",
            "READ",
            "FAILED",
            "RECALLED",
            "DELETED_HARD",
            "DELETED_SOFT",
            "SOMETHING_UNKNOWN",
        ] {
            let mapped = fsm_state_to_status_int(state);
            assert!(
                valid.contains(&mapped),
                "{state} 映射成了 proto 枚举之外的 {mapped}"
            );
        }
    }

    /// 操作历史的类型串是 proto `EventType` 的取值名，覆盖全部取值（W12-R）。期望串照 `event.proto`
    /// 写死；以前只列 9 种，阅后即焚三类等都记成 `EVENT_TYPE_UNSPECIFIED`。
    #[test]
    fn operation_type_name_is_the_proto_value_name_for_every_event_type() {
        let cases = [
            (0, "EVENT_TYPE_UNSPECIFIED"),
            (1, "EVENT_MESSAGE"),
            (2, "EVENT_MESSAGE_RECALL"),
            (3, "EVENT_MESSAGE_EDIT"),
            (4, "EVENT_MESSAGE_DELETE"),
            (5, "EVENT_READ_RECEIPT"),
            (6, "EVENT_CONVERSATION_UPDATE"),
            (7, "EVENT_CONVERSATION_DELETE"),
            (8, "EVENT_REACTION"),
            (9, "EVENT_PIN"),
            (10, "EVENT_UNPIN"),
            (11, "EVENT_MARK"),
            (12, "EVENT_UNMARK"),
            (13, "EVENT_MESSAGE_RETENTION_SCHEDULED"),
            (14, "EVENT_MESSAGE_RETENTION_EXPIRED"),
            (15, "EVENT_MESSAGE_RETENTION_PURGED"),
            (16, "EVENT_CUSTOM"),
        ];
        for (value, name) in cases {
            assert_eq!(operation_type_name(value), name, "{value}");
        }
        assert_eq!(operation_type_name(-1), "EVENT_TYPE_UNSPECIFIED");
        assert_eq!(operation_type_name(99), "EVENT_TYPE_UNSPECIFIED");
    }

    /// 操作历史的身份与事件流同键（W13-R1）：有会话 ID 时取（会话，seq），没有时两列为 NULL。
    #[test]
    fn operation_history_identity_follows_the_event_stream_key() {
        let event = Event {
            conversation_id: "conv-a".to_string(),
            conversation_seq: 42,
            ..Default::default()
        };
        assert_eq!(
            operation_history_identity(&event),
            (Some("conv-a"), Some(42))
        );

        let without_conversation = Event {
            conversation_seq: 42,
            ..Default::default()
        };
        assert_eq!(
            operation_history_identity(&without_conversation),
            (None, None)
        );
    }
}
