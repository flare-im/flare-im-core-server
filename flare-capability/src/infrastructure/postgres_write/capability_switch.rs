//! Application switch writes share their transaction with the operator's receipt and audit effect.
use flare_im_core_capability_core::ports::StaffCapabilitySwitch;
use sqlx::PgPool;

pub(crate) async fn set_staff_switch(
    pool: &PgPool,
    command: StaffCapabilitySwitch<'_>,
) -> flare_im_server_runtime::error::Result<bool> {
    use flare_im_server_runtime::error::{ErrorCode, FlareError};
    use flare_im_server_runtime::storage::command_idempotency::{self, CommandError, CommandKey};
    use sha2::{Digest, Sha256};

    let key = CommandKey {
        app_id: command.app,
        actor_kind: "staff",
        actor_id: command.employee,
        operation: "capability.set_app_switch",
        request_key: command.key,
    };
    let inputs = serde_json::to_vec(&(command.capability, command.enabled, command.reason))
        .map_err(|_| FlareError::system("invalid capability switch"))?;
    let result = command_idempotency::run(
        pool,
        key,
        Sha256::digest(inputs).into(),
        std::time::Duration::from_secs(7 * 24 * 60 * 60),
        async |tx| {
            persist_switch(tx, command.app, command.capability, command.enabled).await?;
            Ok::<_, sqlx::Error>(Vec::new())
        },
    )
    .await
    .map_err(|error| match error {
        CommandError::Conflict => {
            flare_im_server_runtime::flare_err!(ErrorCode::HttpConflict, "IDEMPOTENCY_CONFLICT")
        }
        CommandError::InvalidKey => flare_im_server_runtime::flare_err!(
            ErrorCode::InvalidParameter,
            "invalid idempotency key"
        ),
        _ => flare_im_server_runtime::flare_err!(
            ErrorCode::ServiceUnavailable,
            "capability command store unavailable"
        ),
    })?;
    Ok(!result.replayed)
}

pub(crate) async fn persist_switch(
    tx: &mut sqlx::PgConnection,
    app_id: &str,
    capability_id: &str,
    enabled: bool,
) -> sqlx::Result<()> {
    sqlx::query(
        r#"
            INSERT INTO public.capability_app_switches (app_id, capability_id, enabled, updated_at)
            VALUES ($1, $2, $3, NOW())
            ON CONFLICT (app_id, capability_id) DO UPDATE SET
                enabled = EXCLUDED.enabled,
                updated_at = NOW()
            "#,
    )
    .bind(app_id)
    .bind(capability_id)
    .bind(enabled)
    .execute(&mut *tx)
    .await?;
    flare_im_core_service_kit::audit_effects::durable::record(
        &mut *tx,
        app_id,
        "capability_switch",
        capability_id,
        if enabled { "enable" } else { "disable" },
    )
    .await?;
    Ok(())
}
