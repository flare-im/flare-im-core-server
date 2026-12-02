//! 单条归档写入与提交追踪。

use super::*;

impl PostgresMessageStore {
    /// 单条归档：认领发送幂等账本 → 写入台账 → 消息行，同一事务。判为重复的消息什么也不写。
    #[instrument(skip(self, ctx, message), fields(message_id = %message.server_id, conversation_id = %message.conversation_id))]
    pub(super) async fn archive_one(
        &self,
        ctx: &Ctx,
        message: &Message,
    ) -> Result<crate::domain::repository::ArchiveOutcome> {
        use crate::infrastructure::persistence::message_columns::*;

        let proto_msg = convert::message_to_proto(message);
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

        let started = std::time::Instant::now();
        let mut tx = self.pool.begin().await?;
        let claims: Vec<LedgerClaim> = LedgerClaim::of(
            &tenant_id,
            &proto_msg.sender_id,
            Some(&proto_msg.client_msg_id),
            &proto_msg.conversation_id,
            &proto_msg.server_id,
            seq,
        )
        .into_iter()
        .collect();
        let mut outcome = claim_send_idempotency(&mut tx, &claims).await?;
        if outcome.is_duplicate(&proto_msg.server_id) {
            // 什么也没写：先到的那条已经入账。
            tx.commit().await?;
            return Ok(outcome);
        }

        // The ledger, message and audit proof become visible together at commit.
        let ledger_result = insert_write_ledger_row(&mut tx, &tenant_id, &proto_msg, seq).await?;

        if ledger_result.rows_affected() == 0 {
            outcome.already_archived.push(proto_msg.server_id.clone());
            tx.commit().await?;
            tracing::trace!(
                tenant_id = %tenant_id,
                message_id = %proto_msg.server_id,
                conversation_id = %proto_msg.conversation_id,
                seq = seq,
                "Message archive skipped by durable write ledger"
            );
            return Ok(outcome);
        }

        insert_archived_message(&mut tx, message, &proto_msg, &tenant_id, seq, &extra_value)
            .await?;

        if let Some(proof) =
            ctx.get_data::<flare_im_core_service_kit::audit_effects::write_proof::VerifiedWrite>()
        {
            proof
                .record(
                    &mut tx,
                    &tenant_id,
                    &proto_msg.server_id,
                    &proto_msg.conversation_id,
                )
                .await
                .map_err(|_| {
                    flare_im_server_runtime::error::FlareError::system(
                        "machine commit audit unavailable",
                    )
                })?;
        }
        let committing = std::time::Instant::now();
        tx.commit().await?;
        trace_archive_commit(
            &proto_msg.client_msg_id,
            started,
            committing,
            std::time::Instant::now(),
        );
        Ok(outcome)
    }
}

/// 写入台账；冲突（已归档过）时影响行数为 0。
async fn insert_write_ledger_row(
    tx: &mut sqlx::Transaction<'_, Postgres>,
    tenant_id: &str,
    proto_msg: &flare_proto::common::Message,
    seq: i64,
) -> Result<sqlx::postgres::PgQueryResult> {
    sqlx::query(
        r#"
        INSERT INTO message_write_ledger (
            tenant_id, server_id, conversation_id, seq, write_state, archive_persisted_at
        )
        VALUES ($1, $2, $3, $4, $5, CURRENT_TIMESTAMP)
        ON CONFLICT (tenant_id, server_id) DO NOTHING
        "#,
    )
    .bind(tenant_id)
    .bind(&proto_msg.server_id)
    .bind(&proto_msg.conversation_id)
    .bind(seq)
    .bind(MessageWriteStage::ArchivePersisted.as_str())
    .execute(&mut **tx)
    .await
    .map_err(|err| {
        tracing::error!(
            error = %err,
            message_id = %proto_msg.server_id,
            conversation_id = %proto_msg.conversation_id,
            seq,
            "insert message write ledger failed"
        );
        flare_im_server_runtime::error::FlareError::system(format!(
            "insert message write ledger failed message_id={} conversation_id={} seq={}: {err}",
            proto_msg.server_id, proto_msg.conversation_id, seq
        ))
    })
}

async fn insert_archived_message(
    tx: &mut sqlx::Transaction<'_, Postgres>,
    message: &Message,
    proto_msg: &flare_proto::common::Message,
    tenant_id: &str,
    seq: i64,
    extra_value: &serde_json::Map<String, serde_json::Value>,
) -> Result<()> {
    use crate::infrastructure::persistence::message_columns::*;

    let created_at_dt = get_message_timestamp(proto_msg);
    let content_bytes = message_content_bytes(proto_msg.content.as_ref());
    let (burn_enabled, burn_after_read_seconds, burn_status, first_read_at, burn_at, burned_at) =
        legacy_retention_columns(message);

    sqlx::query(
        r#"
        INSERT INTO messages (
            tenant_id, server_id, conversation_id, client_msg_id, sender_id, sender_name, sender_avatar,
            channel_id, thread_id, source, seq, timestamp, conversation_type, message_type, content,
            status, burn_enabled, burn_after_read_seconds, burn_status, first_read_at, burn_at,
            burned_at, offline_push_info, extra, extensions, created_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26)
        ON CONFLICT (tenant_id, server_id, created_at) DO NOTHING
        "#,
    )
    .bind(tenant_id)
    .bind(&proto_msg.server_id)
    .bind(&proto_msg.conversation_id)
    .bind(if proto_msg.client_msg_id.is_empty() { None::<String> } else { Some(proto_msg.client_msg_id.clone()) })
    .bind(&proto_msg.sender_id)
    .bind(if message.sender_name.is_empty() { None::<String> } else { Some(message.sender_name.clone()) })
    .bind(if message.sender_avatar.is_empty() { None::<String> } else { Some(message.sender_avatar.clone()) })
    .bind(if proto_msg.channel_id.is_empty() { None::<String> } else { Some(proto_msg.channel_id.clone()) })
    .bind(proto_msg.thread_id.clone().filter(|thread_id| !thread_id.is_empty()))
    .bind(proto_msg.source)
    .bind(seq)
    .bind(created_at_dt)
    .bind(proto_msg.conversation_type)
    .bind(proto_msg.message_type)
    .bind(content_bytes)
    .bind(proto_msg.status)
    .bind(burn_enabled)
    .bind(burn_after_read_seconds)
    .bind(burn_status)
    .bind(first_read_at)
    .bind(burn_at)
    .bind(burned_at)
    .bind(offline_push_info_to_json(proto_msg.offline_push_info.as_ref()))
    .bind(to_value(extra_value)?)
    .bind(extensions_to_json(&proto_msg.extensions))
    .bind(created_at_dt)
    .execute(&mut **tx)
    .await
    .map_err(|err| {
        tracing::error!(
            error = %err,
            message_id = %proto_msg.server_id,
            conversation_id = %proto_msg.conversation_id,
            seq,
            "insert message archive failed"
        );
        flare_im_server_runtime::error::FlareError::system(format!(
            "insert message archive failed message_id={} conversation_id={} seq={}: {err}",
            proto_msg.server_id,
            proto_msg.conversation_id,
            seq
        ))
    })?;
    Ok(())
}

pub(super) fn trace_archive_commit(
    client_id: &str,
    started: std::time::Instant,
    committing: std::time::Instant,
    committed: std::time::Instant,
) {
    tracing::trace!(target: "flare_storage_writer::archive_commit", client_id,
        transaction_us = (committed - started).as_micros() as u64,
        commit_us = (committed - committing).as_micros() as u64,
        observed_unix_us = chrono::Utc::now().timestamp_micros(),
        "archive transaction committed");
}
