use flare_core_initialize::ensure;
use flare_im_server_runtime::error::{FlareError, Result};
use sqlx::{Connection, PgConnection, postgres::PgConnectOptions};
use std::{str::FromStr, time::Duration};

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if args == ["--help"] {
        println!(
            "flare-core-initialize\nRequires FLARE_CORE_INITIAL_DATABASE_URL and FLARE_CORE_INITIAL_DATABASE. Initializes a fresh empty owned database with the single initial model, or verifies one it already initialized. A database with another structure is rebuilt, never upgraded. Isolated database-owner core_initialize login required."
        );
        return Ok(());
    }
    ensure(args.is_empty(), "usage: flare-core-initialize [--help]")?;
    let url = std::env::var("FLARE_CORE_INITIAL_DATABASE_URL")
        .map_err(|_| FlareError::system("FLARE_CORE_INITIAL_DATABASE_URL is required"))?;
    let expected = std::env::var("FLARE_CORE_INITIAL_DATABASE")
        .map_err(|_| FlareError::system("FLARE_CORE_INITIAL_DATABASE is required"))?;
    ensure(
        !expected.is_empty()
            && !["postgres", "template0", "template1"].contains(&expected.as_str()),
        "explicit Core target database required",
    )?;
    let options = PgConnectOptions::from_str(&url)
        .map_err(|_| FlareError::system("invalid Core initializer configuration"))?;
    ensure(
        options.get_database() == Some(expected.as_str()),
        "Core initial target differs from expected database",
    )?;
    let mut connection = tokio::time::timeout(
        Duration::from_secs(10),
        PgConnection::connect_with(&options),
    )
    .await
    .map_err(|_| FlareError::system("Core initializer connection timed out"))?
    .map_err(|_| FlareError::system("Core initializer database unavailable"))?;
    let result = flare_core_initialize::initialize(&mut connection).await;
    let _ = connection.close().await;
    println!(
        "{}",
        serde_json::json!({"schema":"flare.core.initialization/v2","operation":"initialize","changed":result?})
    );
    Ok(())
}
