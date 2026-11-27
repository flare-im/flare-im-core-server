//! 发送幂等账本：认领、耐久度与过期清理。

use super::*;

/// 发送幂等账本里一条消息要认领的键与它的结果。
pub(super) struct LedgerClaim {
    pub(super) tenant_id: String,
    pub(super) sender_id: String,
    pub(super) client_msg_id: String,
    pub(super) conversation_id: String,
    pub(super) server_id: String,
    pub(super) seq: i64,
}

impl LedgerClaim {
    /// 没有 `client_msg_id` 的消息无从按发送去重，不入账。
    pub(super) fn of(
        tenant_id: &str,
        sender_id: &str,
        client_msg_id: Option<&str>,
        conversation_id: &str,
        server_id: &str,
        seq: i64,
    ) -> Option<Self> {
        let client_msg_id = client_msg_id.filter(|id| !id.trim().is_empty())?;
        Some(Self {
            tenant_id: tenant_id.to_string(),
            sender_id: sender_id.to_string(),
            client_msg_id: client_msg_id.to_string(),
            conversation_id: conversation_id.to_string(),
            server_id: server_id.to_string(),
            seq,
        })
    }
}

/// 账本行写入时消息已落库：重发拿回的结果按已持久化回复。
pub(super) const LEDGER_DURABILITY: i16 = flare_proto::common::SendAckDurability::Persisted as i16;

/// 在写消息的事务里认领发送幂等账本键，返回账本的结论。
///
/// 先 `INSERT … ON CONFLICT DO NOTHING` 认领；没认领到的键另起一条语句读出占用者（READ COMMITTED 下，
/// 冲突等待期间别的事务提交的行要到新语句才看得见；同一批里先认领的行本事务也看得见）：
/// - 占用者就是这条消息（重投；或写入台账里已没有它而账本还在）：照常写入；
/// - 占用者是同一会话的另一条消息：同一次发送的第二条，不写入。
pub(super) async fn claim_send_idempotency(
    conn: &mut sqlx::PgConnection,
    claims: &[LedgerClaim],
) -> Result<crate::domain::repository::ArchiveOutcome> {
    use crate::domain::repository::{ArchiveOutcome, LedgerDuplicate};
    use std::collections::HashSet;

    let mut outcome = ArchiveOutcome::default();
    if claims.is_empty() {
        return Ok(outcome);
    }
    let column = |pick: fn(&LedgerClaim) -> &String| -> Vec<String> {
        claims.iter().map(|claim| pick(claim).clone()).collect()
    };
    let tenant_ids = column(|claim| &claim.tenant_id);
    let sender_ids = column(|claim| &claim.sender_id);
    let client_msg_ids = column(|claim| &claim.client_msg_id);
    let seqs: Vec<i64> = claims.iter().map(|claim| claim.seq).collect();

    let claimed: Vec<(String,)> = sqlx::query_as(
        r#"
        INSERT INTO message_idempotency_ledger (
            tenant_id, sender_id, client_msg_id, conversation_id, server_id,
            conversation_seq, durability, created_at
        )
        SELECT tenant_id, sender_id, client_msg_id, conversation_id, server_id,
               conversation_seq, $7, CURRENT_TIMESTAMP
          FROM UNNEST($1::text[], $2::text[], $3::text[], $4::text[], $5::text[], $6::bigint[])
               WITH ORDINALITY AS claim(
                   tenant_id, sender_id, client_msg_id, conversation_id, server_id,
                   conversation_seq, position
               )
         ORDER BY position
        ON CONFLICT (tenant_id, sender_id, conversation_id, client_msg_id) DO NOTHING
        RETURNING server_id
        "#,
    )
    .bind(&tenant_ids)
    .bind(&sender_ids)
    .bind(&client_msg_ids)
    .bind(column(|claim| &claim.conversation_id))
    .bind(column(|claim| &claim.server_id))
    .bind(&seqs)
    .bind(LEDGER_DURABILITY)
    .fetch_all(&mut *conn)
    .await
    .map_err(|err| {
        flare_im_server_runtime::error::FlareError::system(format!(
            "claim message idempotency ledger failed batch_size={}: {err}",
            claims.len()
        ))
    })?;
    let claimed: HashSet<String> = claimed.into_iter().map(|(server_id,)| server_id).collect();
    if claimed.len() == claims.len() {
        return Ok(outcome);
    }

    let unclaimed: Vec<&LedgerClaim> = claims
        .iter()
        .filter(|claim| !claimed.contains(&claim.server_id))
        .collect();
    let occupants = read_ledger_occupants(conn, &unclaimed).await?;

    for claim in unclaimed {
        let key = (
            claim.tenant_id.clone(),
            claim.sender_id.clone(),
            claim.conversation_id.clone(),
            claim.client_msg_id.clone(),
        );
        // 读不到占用者：认领与读取之间已被保留期清理删掉，按新消息写入。
        let Some(server_id) = occupants.get(&key) else {
            continue;
        };
        if *server_id == claim.server_id {
            continue;
        }
        outcome.duplicates.push(LedgerDuplicate {
            server_id: claim.server_id.clone(),
            original_server_id: server_id.clone(),
        });
    }
    Ok(outcome)
}

/// 读出没认领到的键的占用者：(租户, 发送者, 会话, client_msg_id) → 占用者的 server_id。
async fn read_ledger_occupants(
    conn: &mut sqlx::PgConnection,
    unclaimed: &[&LedgerClaim],
) -> Result<std::collections::HashMap<(String, String, String, String), String>> {
    use std::collections::HashMap;

    let occupants: Vec<(String, String, String, String, String)> = sqlx::query_as(
        r#"
        SELECT ledger.tenant_id, ledger.sender_id, ledger.client_msg_id,
               ledger.conversation_id, ledger.server_id
          FROM message_idempotency_ledger AS ledger
          JOIN UNNEST($1::text[], $2::text[], $3::text[], $4::text[]) AS claim(tenant_id, sender_id, client_msg_id, conversation_id)
            ON ledger.tenant_id = claim.tenant_id
           AND ledger.sender_id = claim.sender_id
           AND ledger.client_msg_id = claim.client_msg_id
           AND ledger.conversation_id = claim.conversation_id
        "#,
    )
    .bind(
        unclaimed
            .iter()
            .map(|claim| claim.tenant_id.clone())
            .collect::<Vec<_>>(),
    )
    .bind(
        unclaimed
            .iter()
            .map(|claim| claim.sender_id.clone())
            .collect::<Vec<_>>(),
    )
    .bind(
        unclaimed
            .iter()
            .map(|claim| claim.client_msg_id.clone())
            .collect::<Vec<_>>(),
    )
    .bind(unclaimed.iter().map(|claim| claim.conversation_id.clone()).collect::<Vec<_>>())
    .fetch_all(&mut *conn)
    .await
    .map_err(|err| {
        flare_im_server_runtime::error::FlareError::system(format!(
            "read message idempotency ledger occupants failed: {err}"
        ))
    })?;
    let occupants: HashMap<(String, String, String, String), String> = occupants
        .into_iter()
        .map(
            |(tenant_id, sender_id, client_msg_id, conversation_id, server_id)| {
                (
                    (tenant_id, sender_id, conversation_id, client_msg_id),
                    server_id,
                )
            },
        )
        .collect();
    Ok(occupants)
}

/// 删一批过期账本行：先锁定至多 `$2` 行再按主键删，多个 Writer 实例同时清理时互相跳过已锁的行。
pub(super) const DELETE_EXPIRED_LEDGER_SQL: &str = r#"
WITH batch AS MATERIALIZED (
    SELECT tenant_id, sender_id, conversation_id, client_msg_id
      FROM message_idempotency_ledger
     WHERE created_at < $1
     ORDER BY created_at
     LIMIT $2
       FOR UPDATE SKIP LOCKED
)
DELETE FROM message_idempotency_ledger AS ledger
 USING batch
 WHERE ledger.tenant_id = batch.tenant_id
   AND ledger.sender_id = batch.sender_id
   AND ledger.conversation_id = batch.conversation_id
    AND ledger.client_msg_id = batch.client_msg_id
"#;

impl crate::domain::repository::IdempotencyLedgerRetention for PostgresMessageStore {
    async fn delete_created_before(
        &self,
        cutoff: chrono::DateTime<chrono::Utc>,
        limit: u32,
    ) -> Result<u64> {
        let result = sqlx::query(DELETE_EXPIRED_LEDGER_SQL)
            .bind(cutoff)
            .bind(i64::from(limit.max(1)))
            .execute(&self.pool)
            .await
            .map_err(|err| {
                flare_im_server_runtime::error::FlareError::system(format!(
                    "delete expired message idempotency ledger rows failed: {err}"
                ))
            })?;
        Ok(result.rows_affected())
    }
}
