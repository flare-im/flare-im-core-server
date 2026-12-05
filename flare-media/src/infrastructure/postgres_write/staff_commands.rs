use flare_im_server_runtime::{
    error::{ErrorCode, FlareError, Result},
    storage::command_idempotency::{self, CommandError, CommandKey},
};
use sqlx::{PgConnection, PgPool};

use crate::domain::StaffMediaCommand;

pub(super) fn db_error(_: sqlx::Error) -> FlareError {
    flare_im_server_runtime::flare_err!(
        ErrorCode::ServiceUnavailable,
        "media command store unavailable"
    )
}

pub(super) async fn run(
    pool: &PgPool,
    command: &StaffMediaCommand,
    apply: impl for<'tx> AsyncFnOnce(&'tx mut PgConnection) -> Result<Vec<u8>>,
) -> Result<Vec<u8>> {
    command_idempotency::run(
        pool,
        CommandKey {
            app_id: &command.scope,
            actor_kind: "staff",
            actor_id: &command.actor,
            operation: command.operation,
            request_key: &command.key,
        },
        command.fingerprint,
        std::time::Duration::from_secs(7 * 24 * 60 * 60),
        apply,
    )
    .await
    .map(|result| result.payload)
    .map_err(|error| match error {
        CommandError::Conflict => {
            flare_im_server_runtime::flare_err!(ErrorCode::HttpConflict, "IDEMPOTENCY_CONFLICT")
        }
        CommandError::InvalidKey => {
            flare_im_server_runtime::flare_err!(ErrorCode::InvalidParameter, "invalid command key")
        }
        CommandError::Command(error) => error,
        _ => flare_im_server_runtime::flare_err!(
            ErrorCode::ServiceUnavailable,
            "media command store unavailable"
        ),
    })
}

pub(super) async fn replace_grants_in(
    tx: &mut PgConnection,
    app: &str,
    file_id: &str,
    users: &[String],
) -> Result<()> {
    sqlx::query("SET LOCAL lock_timeout='2s'")
        .execute(&mut *tx)
        .await
        .map_err(db_error)?;
    sqlx::query("SET LOCAL statement_timeout='3s'")
        .execute(&mut *tx)
        .await
        .map_err(db_error)?;
    let exists: Option<String> = sqlx::query_scalar(
        "SELECT file_id FROM media_assets WHERE app_id=$1 AND file_id=$2 FOR UPDATE",
    )
    .bind(app)
    .bind(file_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(db_error)?;
    if exists.is_none() {
        return Err(flare_im_server_runtime::flare_err!(
            ErrorCode::MessageNotFound,
            "media asset not found"
        ));
    }
    let existing: Vec<String> = sqlx::query_scalar(
        "SELECT user_id FROM media_read_grants WHERE app_id=$1 AND file_id=$2 ORDER BY user_id",
    )
    .bind(app)
    .bind(file_id)
    .fetch_all(&mut *tx)
    .await
    .map_err(db_error)?;
    if existing != users {
        sqlx::query("DELETE FROM media_read_grants WHERE app_id=$1 AND file_id=$2")
            .bind(app)
            .bind(file_id)
            .execute(&mut *tx)
            .await
            .map_err(db_error)?;
        sqlx::query(
            "INSERT INTO media_read_grants(app_id,file_id,user_id) SELECT $1,$2,unnest($3::text[])",
        )
        .bind(app)
        .bind(file_id)
        .bind(users)
        .execute(&mut *tx)
        .await
        .map_err(db_error)?;
        flare_im_core_service_kit::audit_effects::durable::record(
            tx,
            app,
            "media_read_grants",
            file_id,
            "replace",
        )
        .await
        .map_err(db_error)?;
    }
    Ok(())
}

pub(super) async fn receipt(pool: &PgPool, command: &StaffMediaCommand) -> Result<Option<Vec<u8>>> {
    let saved: Option<(Vec<u8>, Option<Vec<u8>>)> = sqlx::query_as(
        "SELECT fingerprint, outcome FROM command_idempotency
         WHERE app_id=$1 AND actor_kind='staff' AND actor_id=$2 AND operation=$3 AND request_key=$4
           AND expires_at>clock_timestamp()",
    )
    .bind(&command.scope)
    .bind(&command.actor)
    .bind(command.operation)
    .bind(&command.key)
    .fetch_optional(pool)
    .await
    .map_err(db_error)?;
    match saved {
        Some((fingerprint, _)) if fingerprint.as_slice() != command.fingerprint => Err(
            flare_im_server_runtime::flare_err!(ErrorCode::HttpConflict, "IDEMPOTENCY_CONFLICT"),
        ),
        Some((_, Some(payload))) => Ok(Some(payload)),
        Some((_, None)) => Err(FlareError::system("incomplete media command receipt")),
        None => Ok(None),
    }
}
