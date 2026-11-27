//! 批量归档：VALUES 多行插入，每次尝试一个事务，失败按指数退避重试。

use std::collections::HashSet;
use std::time::Duration;

use sqlx::QueryBuilder;

use super::*;

/// 一行待写入消息的列，顺序与 `INSERT INTO messages` 的列一致。
type ArchiveRow = (
    String,
    String,
    String,
    Option<String>,
    String,
    Option<String>,
    Option<String>,
    Option<String>,
    Option<String>,
    i32,
    i64,
    chrono::DateTime<chrono::Utc>,
    i32,
    i32,
    Option<Vec<u8>>,
    i32,
    bool,
    Option<i64>,
    i32,
    Option<i64>,
    Option<i64>,
    Option<i64>,
    serde_json::Value,
    serde_json::Value,
    serde_json::Value,
    chrono::DateTime<chrono::Utc>,
);

/// 一次尝试的可重试失败：错误、退避前的告警，以及最后一次尝试时是否原样返回这个错误。
struct AttemptFailure {
    error: flare_im_server_runtime::error::FlareError,
    retry_message: &'static str,
    return_on_last: bool,
}

impl AttemptFailure {
    fn new(
        error: flare_im_server_runtime::error::FlareError,
        retry_message: &'static str,
        return_on_last: bool,
    ) -> Self {
        Self {
            error,
            retry_message,
            return_on_last,
        }
    }
}

impl PostgresMessageStore {
    /// 使用 VALUES 多行插入进行批量存储（优化版本）
    ///
    /// 此方法使用 sqlx::QueryBuilder 构建批量 INSERT 语句，
    /// 利用 TimescaleDB 的批量插入优化，性能比循环插入提升 10-100 倍
    ///
    /// 错误处理和重试：
    /// - 事务失败时自动重试（最多 3 次）
    /// - 使用指数退避策略
    ///
    /// 每次尝试都在同一事务里先认领发送幂等账本，判为重复的行不进写入台账、也不写消息行。
    pub(super) async fn store_archive_batch_values(
        &self,
        ctx: &Ctx,
        messages: &[Message],
    ) -> Result<crate::domain::repository::ArchiveOutcome> {
        let prepared_data = prepare_archive_rows(ctx, messages)?;
        let claims: Vec<LedgerClaim> = prepared_data
            .iter()
            .filter_map(|row| {
                LedgerClaim::of(&row.0, &row.4, row.3.as_deref(), &row.2, &row.1, row.10)
            })
            .collect();

        // 重试机制（最多 3 次）
        let max_retries = 3;
        let mut last_error: Option<flare_im_server_runtime::error::FlareError> = None;

        for attempt in 0..max_retries {
            let failure = match self
                .archive_batch_attempt(ctx, messages.len(), &prepared_data, &claims, attempt)
                .await?
            {
                Ok(outcome) => return Ok(outcome),
                Err(failure) => failure,
            };
            if attempt < max_retries - 1 {
                // 指数退避：1s, 2s, 4s
                let backoff = Duration::from_millis(1000 * (1 << attempt));
                tracing::warn!(
                    attempt = attempt + 1,
                    backoff_ms = backoff.as_millis(),
                    "{}",
                    failure.retry_message
                );
                last_error = Some(failure.error);
                tokio::time::sleep(backoff).await;
                continue;
            }
            if failure.return_on_last {
                return Err(failure.error);
            }
            last_error = Some(failure.error);
        }

        // 所有重试都失败
        Err(flare_im_server_runtime::error::FlareError::system(format!(
            "Failed to batch insert {} messages after {} attempts: {}",
            messages.len(),
            max_retries,
            last_error
                .map(|e| e.to_string())
                .unwrap_or_else(|| "Unknown error".to_string())
        )))
    }

    /// 一次尝试：同一事务里认领发送幂等账本 → 写入台账 → 消息行。外层错误立即返回，内层错误可重试。
    async fn archive_batch_attempt(
        &self,
        ctx: &Ctx,
        batch_size: usize,
        prepared_data: &[ArchiveRow],
        claims: &[LedgerClaim],
        attempt: u32,
    ) -> Result<std::result::Result<crate::domain::repository::ArchiveOutcome, AttemptFailure>>
    {
        // 使用事务确保原子性
        let started = std::time::Instant::now();
        let mut tx = match self.pool.begin().await {
            Ok(tx) => tx,
            Err(e) => {
                return Ok(Err(AttemptFailure::new(
                    flare_im_server_runtime::error::FlareError::from(e),
                    "Failed to begin transaction, retrying after backoff",
                    true,
                )));
            }
        };

        let mut outcome = match claim_send_idempotency(&mut tx, claims).await {
            Ok(outcome) => outcome,
            Err(e) => {
                let _ = tx.rollback().await;
                return Ok(Err(AttemptFailure::new(
                    e,
                    "Failed to claim message idempotency ledger batch, retrying after backoff",
                    true,
                )));
            }
        };
        // 判为重复的行整行跳过；同批其余行照常写入。
        let candidates: Vec<_> = prepared_data
            .iter()
            .filter(|row| !outcome.is_duplicate(&row.1))
            .collect();
        if candidates.is_empty() {
            tx.commit().await?;
            return Ok(Ok(outcome));
        }

        let inserted_ledger_rows = match insert_write_ledger_rows(&mut tx, &candidates).await {
            Ok(rows) => rows,
            Err(e) => {
                let _ = tx.rollback().await;
                return Ok(Err(AttemptFailure::new(
                    flare_im_server_runtime::error::FlareError::from(e),
                    "Failed to insert message write ledger batch, retrying after backoff",
                    true,
                )));
            }
        };

        let inserted_keys: HashSet<(String, String)> = inserted_ledger_rows.into_iter().collect();
        outcome.already_archived.extend(
            candidates
                .iter()
                .filter(|row| !inserted_keys.contains(&(row.0.clone(), row.1.clone())))
                .map(|row| row.1.clone()),
        );
        if inserted_keys.is_empty() {
            tx.commit().await?;
            tracing::trace!(
                batch_size,
                "All batch messages were skipped by durable write ledger"
            );
            return Ok(Ok(outcome));
        }

        let rows_to_insert: Vec<_> = candidates
            .iter()
            .copied()
            .filter(|row| inserted_keys.contains(&(row.0.clone(), row.1.clone())))
            .collect();

        // 执行批量插入
        if let Err(e) = insert_message_rows(&mut tx, &rows_to_insert).await {
            let error = flare_im_server_runtime::error::FlareError::system(format!(
                "batch insert message archive failed batch_size={} attempt={}: {e}",
                batch_size,
                attempt + 1
            ));
            // 回滚事务
            let _ = tx.rollback().await;
            return Ok(Err(AttemptFailure::new(
                error,
                "Failed to execute batch insert, retrying after backoff",
                false,
            )));
        }
        if let Err(failure) =
            commit_archive_batch(ctx, tx, &rows_to_insert, started, attempt).await?
        {
            return Ok(Err(failure));
        }
        Ok(Ok(outcome))
    }
}

/// 记写入证明并提交；提交失败可重试。
async fn commit_archive_batch(
    ctx: &Ctx,
    mut tx: sqlx::Transaction<'_, Postgres>,
    rows_to_insert: &[&ArchiveRow],
    started: std::time::Instant,
    attempt: u32,
) -> Result<std::result::Result<(), AttemptFailure>> {
    if let Some(proof) =
        ctx.get_data::<flare_im_core_service_kit::audit_effects::write_proof::VerifiedWrite>()
    {
        for row in rows_to_insert {
            proof
                .record(&mut tx, &row.0, &row.1, &row.2)
                .await
                .map_err(|_| {
                    flare_im_server_runtime::error::FlareError::system(
                        "machine commit audit unavailable",
                    )
                })?;
        }
    }
    // 提交事务
    let committing = std::time::Instant::now();
    if let Err(e) = tx.commit().await {
        return Ok(Err(AttemptFailure::new(
            flare_im_server_runtime::error::FlareError::from(e),
            "Failed to commit transaction, retrying after backoff",
            false,
        )));
    }
    if tracing::enabled!(target: "flare_storage_writer::archive_commit", tracing::Level::TRACE) {
        let committed = std::time::Instant::now();
        for row in rows_to_insert {
            if let Some(id) = &row.3 {
                trace_archive_commit(id, started, committing, committed);
            }
        }
    }
    tracing::info!(
        batch_size = rows_to_insert.len(),
        attempt = attempt + 1,
        "Successfully batch inserted {} messages into TimescaleDB using VALUES",
        rows_to_insert.len()
    );
    Ok(Ok(()))
}

/// 把一批消息转成待写入的列；seq 必须已由 orchestrator 分配。
fn prepare_archive_rows(ctx: &Ctx, messages: &[Message]) -> Result<Vec<ArchiveRow>> {
    use crate::infrastructure::persistence::message_columns::*;

    messages
        .iter()
        .map(|message| -> Result<ArchiveRow> {
            let proto_msg = convert::message_to_proto(message);
            let created_at_dt = get_message_timestamp(&proto_msg);
            let extra_value = build_extra_value(&message.extra)?;
            let seq = i64::try_from(proto_msg.conversation_seq).map_err(|_| {
                flare_im_server_runtime::error::FlareError::system(format!(
                    "invalid seq overflow for message {}",
                    proto_msg.server_id
                ))
            })?;
            if seq <= 0 {
                return Err(flare_im_server_runtime::error::FlareError::system(format!(
                    "invalid seq={}, message must be assigned in orchestrator: {}",
                    seq, proto_msg.server_id
                )));
            }
            let tenant_id = resolve_tenant_id(ctx, &proto_msg.server_id, &extra_value)?;
            let (
                burn_enabled,
                burn_after_read_seconds,
                burn_status,
                first_read_at,
                burn_at,
                burned_at,
            ) = legacy_retention_columns(message);

            Ok((
                tenant_id,
                proto_msg.server_id.clone(),
                proto_msg.conversation_id.clone(),
                if proto_msg.client_msg_id.is_empty() {
                    None
                } else {
                    Some(proto_msg.client_msg_id.clone())
                },
                proto_msg.sender_id.clone(),
                if message.sender_name.is_empty() {
                    None
                } else {
                    Some(message.sender_name.clone())
                },
                if message.sender_avatar.is_empty() {
                    None
                } else {
                    Some(message.sender_avatar.clone())
                },
                if proto_msg.channel_id.is_empty() {
                    None
                } else {
                    Some(proto_msg.channel_id.clone())
                },
                proto_msg
                    .thread_id
                    .clone()
                    .filter(|thread_id| !thread_id.is_empty()),
                proto_msg.source,
                seq,
                created_at_dt,
                proto_msg.conversation_type,
                proto_msg.message_type,
                message_content_bytes(proto_msg.content.as_ref()),
                proto_msg.status,
                burn_enabled,
                burn_after_read_seconds,
                burn_status,
                first_read_at,
                burn_at,
                burned_at,
                offline_push_info_to_json(proto_msg.offline_push_info.as_ref()),
                to_value(&extra_value).unwrap_or_default(),
                extensions_to_json(&proto_msg.extensions),
                created_at_dt,
            ))
        })
        .collect::<Result<Vec<_>>>()
}

/// 写入台账；冲突的行（已归档过）不返回。
async fn insert_write_ledger_rows(
    tx: &mut sqlx::Transaction<'_, Postgres>,
    candidates: &[&ArchiveRow],
) -> std::result::Result<Vec<(String, String)>, sqlx::Error> {
    let mut ledger_builder: QueryBuilder<Postgres> = QueryBuilder::new(
        r#"
        INSERT INTO message_write_ledger (
            tenant_id, server_id, conversation_id, seq, write_state, archive_persisted_at
        )
        "#,
    );
    ledger_builder.push_values(candidates, |mut b, row| {
        let row = *row;
        b.push_bind(&row.0); // tenant_id
        b.push_bind(&row.1); // server_id
        b.push_bind(&row.2); // conversation_id
        b.push_bind(row.10); // seq
        b.push_bind(MessageWriteStage::ArchivePersisted.as_str());
        b.push("CURRENT_TIMESTAMP");
    });
    ledger_builder
        .push(" ON CONFLICT (tenant_id, server_id) DO NOTHING RETURNING tenant_id, server_id");

    ledger_builder.build_query_as().fetch_all(&mut **tx).await
}

async fn insert_message_rows(
    tx: &mut sqlx::Transaction<'_, Postgres>,
    rows_to_insert: &[&ArchiveRow],
) -> std::result::Result<sqlx::postgres::PgQueryResult, sqlx::Error> {
    let mut query_builder: QueryBuilder<Postgres> = QueryBuilder::new(
        r#"
        INSERT INTO messages (
            tenant_id, server_id, conversation_id, client_msg_id, sender_id, sender_name, sender_avatar,
            channel_id, thread_id, source, seq, timestamp, conversation_type, message_type, content,
            status, burn_enabled, burn_after_read_seconds, burn_status, first_read_at, burn_at,
            burned_at, offline_push_info, extra, extensions, created_at
        )
        "#,
    );

    query_builder.push_values(rows_to_insert, |mut b, row| {
        let row = *row;
        b.push_bind(&row.0); // tenant_id
        b.push_bind(&row.1); // server_id
        b.push_bind(&row.2); // conversation_id
        b.push_bind(&row.3); // client_msg_id
        b.push_bind(&row.4); // sender_id
        b.push_bind(&row.5); // sender_name
        b.push_bind(&row.6); // sender_avatar
        b.push_bind(&row.7); // channel_id
        b.push_bind(&row.8); // thread_id
        b.push_bind(row.9); // source
        b.push_bind(row.10); // seq
        b.push_bind(row.11); // timestamp
        b.push_bind(row.12); // conversation_type
        b.push_bind(row.13); // message_type
        b.push_bind(&row.14); // content
        b.push_bind(row.15); // status
        b.push_bind(row.16); // burn_enabled
        b.push_bind(row.17); // burn_after_read_seconds
        b.push_bind(row.18); // burn_status
        b.push_bind(row.19); // first_read_at
        b.push_bind(row.20); // burn_at
        b.push_bind(row.21); // burned_at
        b.push_bind(&row.22); // offline_push_info
        b.push_bind(&row.23); // extra
        b.push_bind(&row.24); // extensions
        b.push_bind(row.25); // created_at
    });

    query_builder.push(" ON CONFLICT (tenant_id, server_id, created_at) DO NOTHING");

    query_builder.build().execute(&mut **tx).await
}
