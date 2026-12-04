use std::collections::BTreeSet;
use std::time::Duration;

use flare_im_core_service_kit::audit_effects::durable::pending_evidence;
use flare_im_server_runtime::error::{ErrorCode, FlareError, Result};
use flare_im_server_runtime::flare_err;
use flare_im_server_runtime::storage::command_idempotency::{self, CommandError, CommandKey};
use sha2::{Digest, Sha256};

use super::{ConversationRepository, RedisConversationRepository, kick_commands::Target};
use crate::domain::write_repo::{
    kick_reason, parse_app_session_member,
    staff_kick::{KickPlan, KickTarget, PhysicalKick, StaffKick},
};

const RETENTION: Duration = Duration::from_secs(7 * 24 * 60 * 60);

impl RedisConversationRepository {
    pub(super) async fn persist_staff_kick(&self, command: &StaffKick<'_>) -> Result<KickPlan> {
        let pool = self.commands.as_ref().ok_or_else(|| {
            flare_err!(
                ErrorCode::ServiceUnavailable,
                "operator command store unavailable"
            )
        })?;
        let key = CommandKey {
            app_id: command.app,
            actor_kind: "staff",
            actor_id: command.employee,
            operation: command.target.operation(),
            request_key: command.key,
        };
        let inputs = serde_json::to_vec(&(command.target, command.reason))
            .map_err(|_| FlareError::system("invalid kick command"))?;
        let fingerprint = Sha256::digest(inputs).into();
        let cutoff_ms = chrono::Utc::now().timestamp_millis();
        let targets = self.snapshot_staff_targets(command).await?;

        let receipt = command_idempotency::run(pool, key, fingerprint, RETENTION, async |tx| {
            let mut plan = KickPlan {
                cutoff_ms,
                targets: Vec::with_capacity(targets.len()),
            };
            for target in targets {
                let physical_id = &target.record.connection_id;
                let evidence =
                    pending_evidence(command.app, "online_connection", physical_id, "retire")?
                        .ok_or_else(|| {
                            sqlx::Error::Protocol("missing operator attribution".into())
                        })?;
                let evidence: serde_json::Value = serde_json::from_str(&evidence)
                    .map_err(|error| sqlx::Error::Encode(Box::new(error)))?;
                let id = uuid::Uuid::new_v4().to_string();
                let stored = serde_json::to_value(&target)
                    .map_err(|error| sqlx::Error::Encode(Box::new(error)))?;
                // Use the command UUID for the worker's physical-target uniqueness. Operator
                // request correlation remains in the separately persisted audit evidence.
                sqlx::query(
                    "INSERT INTO online_kick_commands
                    (id, app_id, request_id, physical_id, target, evidence)
                    VALUES ($1::uuid, $2, $1::uuid::text, $3, $4, $5)",
                )
                .bind(&id)
                .bind(command.app)
                .bind(physical_id)
                .bind(stored)
                .bind(evidence)
                .execute(&mut *tx)
                .await?;
                plan.targets.push(PhysicalKick {
                    command_id: id,
                    user: target.user,
                    device: target.record.device_id,
                });
            }
            serde_json::to_vec(&plan).map_err(|error| sqlx::Error::Encode(Box::new(error)))
        })
        .await
        .map_err(|error| match error {
            CommandError::Conflict => flare_err!(ErrorCode::HttpConflict, "IDEMPOTENCY_CONFLICT"),
            CommandError::InvalidKey => {
                flare_err!(ErrorCode::InvalidParameter, "invalid idempotency key")
            }
            _ => flare_err!(
                ErrorCode::ServiceUnavailable,
                "operator command store unavailable"
            ),
        })?;
        serde_json::from_slice(&receipt.payload)
            .map_err(|_| FlareError::system("invalid kick receipt"))
    }

    async fn snapshot_staff_targets(&self, command: &StaffKick<'_>) -> Result<Vec<Target>> {
        let (users, device, reason) = match command.target {
            KickTarget::App => {
                let mut users = BTreeSet::new();
                let mut cursor = 0;
                loop {
                    let (next, members) = self.scan_app_sessions(command.app, cursor, 200).await?;
                    users.extend(members.iter().filter_map(|member| {
                        parse_app_session_member(member).map(|(user, _)| user.to_owned())
                    }));
                    if next == 0 {
                        break;
                    }
                    cursor = next;
                }
                (users, None, kick_reason::APP_UNAVAILABLE)
            }
            KickTarget::User { user } => (
                BTreeSet::from([user.to_owned()]),
                None,
                kick_reason::DEVICE_KICKED,
            ),
            KickTarget::Device { user, device } => (
                BTreeSet::from([user.to_owned()]),
                Some(device),
                kick_reason::DEVICE_KICKED,
            ),
        };
        let mut connection = self.connection().await?;
        let mut targets = Vec::new();
        for user in users {
            for record in self
                .load_user_records(&mut connection, command.app, &user)
                .await?
            {
                if device.is_none_or(|wanted| record.device_id == wanted)
                    && !record.connection_id.is_empty()
                {
                    targets.push(Target {
                        app: command.app.to_owned(),
                        user: user.clone(),
                        record,
                        reason: reason.to_owned(),
                    });
                }
            }
        }
        Ok(targets)
    }
}
