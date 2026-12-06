//! 能力策略变更审计（生产排障 / 合规；写入失败仅打日志，不阻断 RPC）。

use std::sync::Arc;

use sqlx::PgPool;

use crate::domain::ports::capability_audit::{CapabilityAuditLog, PolicyAuditEvent, StaffIntent};

/// 写入 `capability_audit_log`（Grant / Revoke / SetAppSwitch）。
#[derive(Debug, Clone)]
pub struct PostgresCapabilityAuditLog {
    pool: Arc<PgPool>,
}

impl PostgresCapabilityAuditLog {
    pub fn new(pool: Arc<PgPool>) -> Self {
        Self { pool }
    }
}

#[async_trait::async_trait]
impl CapabilityAuditLog for PostgresCapabilityAuditLog {
    async fn record_staff_effect(
        &self,
        app: &str,
        aggregate: &'static str,
        id: &str,
        action: &'static str,
    ) -> Result<(), String> {
        async {
            let mut tx = self.pool.begin().await?;
            flare_im_core_service_kit::audit_effects::durable::record(
                &mut tx, app, aggregate, id, action,
            )
            .await?;
            tx.commit().await
        }
        .await
        .map_err(|error: sqlx::Error| error.to_string())
    }

    /// The durable Staff effect evidence and a `capability_audit_log` row `plugin_admin_intent`
    /// keeping what the effect event does not carry (the stated reason, the audited target), in
    /// one transaction: both are written or neither.
    async fn record_staff_intent(&self, intent: StaffIntent<'_>) -> Result<(), String> {
        async {
            let mut tx = self.pool.begin().await?;
            flare_im_core_service_kit::audit_effects::durable::record(
                &mut tx,
                intent.app,
                intent.aggregate,
                intent.id,
                intent.action,
            )
            .await?;
            sqlx::query(
                r#"
                INSERT INTO public.capability_audit_log (
                    action, app_id, actor_id, target_user_id, capability_id, detail, trace_id
                )
                VALUES ('plugin_admin_intent', $1, $2, NULL, $3, $4, $5)
                "#,
            )
            .bind(intent.app)
            .bind(intent.actor_id)
            .bind(intent.capability_id)
            .bind(intent.detail.value())
            .bind(intent.trace_id)
            .execute(&mut *tx)
            .await?;
            tx.commit().await
        }
        .await
        .map_err(|error: sqlx::Error| error.to_string())
    }

    async fn record_policy_event(&self, event: PolicyAuditEvent<'_>) {
        let res = sqlx::query(
            r#"
            INSERT INTO public.capability_audit_log (
                action, app_id, actor_id, target_user_id, capability_id, detail, trace_id
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7)
            "#,
        )
        .bind(event.action)
        .bind(event.app_id)
        .bind(event.actor_id)
        .bind(event.target_user_id)
        .bind(event.capability_id)
        .bind(event.detail.value())
        .bind(event.trace_id)
        .execute(self.pool.as_ref())
        .await;

        if let Err(e) = res {
            tracing::error!(error = %e, action = event.action, "capability_audit_log insert failed");
        }
    }
}
