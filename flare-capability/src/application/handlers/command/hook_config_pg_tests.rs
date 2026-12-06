//! 真库：Hook 配置的员工命令。签名密钥更新时留空即沿用、传新值即换钥；每次写入在同一事务里递增
//! 范围版本，Ingest 据此热加载；平台 Hook 只能用平台写码写；应用 Hook 建不出来（H3），用例里的
//! 应用行直接写库；应用不能占用平台和部署 Hook 的名字。
//!
//! 需要 `FLARE_CORE_APP_TEST_DATABASE_URL`（用 `initial/schema.sql` 初始化的库）。用例标了 `#[ignore]`：
//! 默认的 `cargo test` 只记为 ignored，`-- --ignored` 显式运行时变量必须已设置，否则直接失败。只写随机
//! 应用与随机名的行，结束时（含断言失败的 unwind）删除。

use std::sync::Arc;

use flare_im_server_runtime::auth::management::DEPLOYMENT_SCOPE_APP;
use flare_im_server_runtime::auth::management::permission::{HOOKS_DEPLOYMENT_WRITE, HOOKS_WRITE};

use super::{HookConfigCommandHandler, tests::UnreachableProbe};
use crate::application::commands::hook_config::{
    CreateHookConfig, DeleteHookConfig, HookCommandOutcome, HookConfigCommand, HookStaffCommand,
    SetHookStatus, UpdateHookConfig,
};
use crate::domain::aggregate::{
    HookConfigError, HookConfigItem, HookScopeGrant, HookSelectorConfig, HookTransportConfig,
    HookTransportRequest, StoredHookConfig,
};
use crate::domain::read_repo::HookConfigReadRepository;
use crate::infrastructure::postgres_write::hook_config::PostgresHookConfigRepository;

const ENV_DATABASE_URL: &str = "FLARE_CORE_APP_TEST_DATABASE_URL";

fn database_url() -> String {
    std::env::var(ENV_DATABASE_URL).unwrap_or_else(|_| {
        panic!("set {ENV_DATABASE_URL} to a database initialised with initial/schema.sql")
    })
}

fn suffix() -> String {
    uuid::Uuid::new_v4().simple().to_string()[..12].to_string()
}

/// 用例结束时（正常结束或断言失败的 unwind）删掉本用例应用的行。`Drop` 里不能 await、测试的运行时里
/// 也不能 `block_on`，所以另起线程，用自己的运行时与单连接删完再返回。
struct AppRowCleanup {
    url: String,
    app: String,
}

impl Drop for AppRowCleanup {
    fn drop(&mut self) {
        let url = self.url.clone();
        let app = self.app.clone();
        let outcome = std::thread::spawn(move || -> Result<(), String> {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|e| e.to_string())?;
            runtime.block_on(async move {
                let pool = sqlx::postgres::PgPoolOptions::new()
                    .max_connections(1)
                    .connect(&url)
                    .await
                    .map_err(|e| e.to_string())?;
                for sql in [
                    "DELETE FROM hook_configs WHERE app_id = $1",
                    "DELETE FROM hook_config_versions WHERE scope = $1",
                    "DELETE FROM hook_deployment_summary WHERE service = $1",
                ] {
                    sqlx::query(sql)
                        .bind(&app)
                        .execute(&pool)
                        .await
                        .map_err(|e| e.to_string())?;
                }
                pool.close().await;
                Ok(())
            })
        })
        .join();
        if !matches!(outcome, Ok(Ok(()))) {
            eprintln!("hook admin test rows were not cleaned up: {outcome:?}");
        }
    }
}

fn cleanup(app: &str) -> AppRowCleanup {
    AppRowCleanup {
        url: database_url(),
        app: app.to_string(),
    }
}

fn employee(app: &str) -> HookScopeGrant {
    HookScopeGrant {
        app_id: app.into(),
        platform: false,
        permission: Some(HOOKS_WRITE.into()),
    }
}

fn platform_employee() -> HookScopeGrant {
    HookScopeGrant {
        app_id: DEPLOYMENT_SCOPE_APP.into(),
        platform: true,
        permission: Some(HOOKS_DEPLOYMENT_WRITE.into()),
    }
}

async fn repository() -> Arc<PostgresHookConfigRepository> {
    Arc::new(
        PostgresHookConfigRepository::new(&database_url())
            .await
            .unwrap(),
    )
}

fn handler(repository: &Arc<PostgresHookConfigRepository>) -> HookConfigCommandHandler {
    HookConfigCommandHandler::new(
        repository.clone(),
        repository.clone(),
        Arc::new(UnreachableProbe),
    )
}

/// 测试只看库里的结果，回执不编码。
fn no_receipt(_: &HookCommandOutcome) -> Vec<u8> {
    Vec::new()
}

async fn run(
    handler: &HookConfigCommandHandler,
    grant: HookScopeGrant,
    command: HookConfigCommand,
) -> Result<(), HookConfigError> {
    handler
        .execute(
            HookStaffCommand {
                grant,
                actor_id: "employee-hooks".into(),
                request_key: uuid::Uuid::new_v4().to_string(),
                fingerprint: [7; 32],
            },
            command,
            no_receipt,
        )
        .await
        .map(drop)
}

/// 应用 Hook：命令建不出来，直接写行。
async fn seed(
    repository: &PostgresHookConfigRepository,
    app: &str,
    name: &str,
    endpoint: &str,
    secret: Option<&str>,
) -> String {
    let item = HookConfigItem {
        name: name.into(),
        description: None,
        enabled: true,
        order: 900,
        timeout_ms: 1000,
        require_success: true,
        selector: HookSelectorConfig::default(),
        transport: HookTransportConfig::Webhook {
            endpoint: endpoint.into(),
            secret: secret.map(str::to_string),
            headers: Default::default(),
        },
        metadata: Default::default(),
    };
    let mut tx = repository.connection_pool().begin().await.unwrap();
    let id = PostgresHookConfigRepository::save_in(&mut tx, Some(app), "pre_send", &item, None)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    id.to_string()
}

fn webhook_transport(endpoint: &str, secret: &str) -> HookTransportRequest {
    HookTransportRequest {
        kind: "webhook".into(),
        endpoint: endpoint.into(),
        secret: secret.into(),
        timeout_ms: 1000,
        ..Default::default()
    }
}

fn create(name: &str, hook_type: &str, transport: HookTransportRequest) -> HookConfigCommand {
    HookConfigCommand::Create(CreateHookConfig {
        name: name.into(),
        hook_type: hook_type.into(),
        order: 900,
        required: false,
        transport: Some(transport),
        selector: None,
    })
}

fn update_transport(hook_id: &str, transport: HookTransportRequest) -> HookConfigCommand {
    HookConfigCommand::Update(UpdateHookConfig {
        hook_id: hook_id.into(),
        transport: Some(transport),
        ..Default::default()
    })
}

fn set_status(hook_id: &str, enabled: bool) -> HookConfigCommand {
    HookConfigCommand::SetStatus(SetHookStatus {
        hook_id: hook_id.into(),
        enabled,
    })
}

fn delete(hook_id: &str) -> HookConfigCommand {
    HookConfigCommand::Delete(DeleteHookConfig {
        hook_id: hook_id.into(),
    })
}

async fn stored(repository: &PostgresHookConfigRepository, hook_id: &str) -> StoredHookConfig {
    repository
        .get_by_id(hook_id.parse().unwrap())
        .await
        .unwrap()
        .unwrap()
}

fn signed_with(stored: &StoredHookConfig, expected: &str) -> bool {
    matches!(
        &stored.item.transport,
        HookTransportConfig::Webhook { secret: Some(s), .. } if s == expected
    )
}

/// 照读回的配置写回（密钥为空）沿用原密钥；传新值即换钥；密钥照常存在库里，Ingest 要用它签名。
#[tokio::test]
#[ignore = "requires FLARE_CORE_APP_TEST_DATABASE_URL pointing at a database initialised with initial/schema.sql"]
async fn an_empty_secret_keeps_the_stored_one_and_a_new_one_rotates_it() {
    let repository = repository().await;
    let handler = handler(&repository);
    let run_id = suffix();
    let app = format!("tw{run_id}");
    let _cleanup = cleanup(&app);
    let first_secret = format!("first-{run_id}");
    let rotated_secret = format!("rotated-{run_id}");
    let endpoint = "https://hooks.example.com/w";
    let hook_id = seed(
        &repository,
        &app,
        &format!("hook-{run_id}"),
        endpoint,
        Some(&first_secret),
    )
    .await;

    run(
        &handler,
        employee(&app),
        update_transport(&hook_id, webhook_transport(endpoint, "")),
    )
    .await
    .unwrap();
    assert!(signed_with(
        &stored(&repository, &hook_id).await,
        &first_secret
    ));

    run(
        &handler,
        employee(&app),
        update_transport(&hook_id, webhook_transport(endpoint, &rotated_secret)),
    )
    .await
    .unwrap();
    assert!(signed_with(
        &stored(&repository, &hook_id).await,
        &rotated_secret
    ));
}

async fn scope_version(repository: &PostgresHookConfigRepository, app: &str) -> i64 {
    sqlx::query_scalar("SELECT version FROM hook_config_versions WHERE scope = $1")
        .bind(app)
        .fetch_one(repository.connection_pool().as_ref())
        .await
        .unwrap()
}

/// 每种写入都让这个应用的版本前进：Ingest 只取版本晚于已加载版本的范围，漏掉的写入永远不生效。
#[tokio::test]
#[ignore = "requires FLARE_CORE_APP_TEST_DATABASE_URL pointing at a database initialised with initial/schema.sql"]
async fn every_write_bumps_the_scope_version() {
    let repository = repository().await;
    let handler = handler(&repository);
    let run_id = suffix();
    let app = format!("tv{run_id}");
    let _cleanup = cleanup(&app);
    let endpoint = "https://hooks.example.com/v";

    let hook_id = seed(&repository, &app, &format!("hook-{run_id}"), endpoint, None).await;
    let after_create = scope_version(&repository, &app).await;

    run(
        &handler,
        employee(&app),
        update_transport(&hook_id, webhook_transport(endpoint, "")),
    )
    .await
    .unwrap();
    let after_update = scope_version(&repository, &app).await;
    assert!(after_update > after_create);

    run(&handler, employee(&app), set_status(&hook_id, false))
        .await
        .unwrap();
    let after_disable = scope_version(&repository, &app).await;
    assert!(after_disable > after_update);

    // 状态没变不算写入。
    run(&handler, employee(&app), set_status(&hook_id, false))
        .await
        .unwrap();
    assert_eq!(scope_version(&repository, &app).await, after_disable);

    run(&handler, employee(&app), delete(&hook_id))
        .await
        .unwrap();
    assert!(scope_version(&repository, &app).await > after_disable);
}

/// 点位只有发送前，保留头不能写，`local` 不是库里的目标；被拒的请求什么也没写。
#[tokio::test]
#[ignore = "requires FLARE_CORE_APP_TEST_DATABASE_URL pointing at a database initialised with initial/schema.sql"]
async fn removed_hook_types_and_reserved_headers_are_rejected() {
    let repository = repository().await;
    let handler = handler(&repository);
    let run_id = suffix();
    let transport = || webhook_transport("https://hooks.example.com/t", "");
    for hook_type in ["post_send", "delivery", "recall", "message_read", "custom"] {
        let error = run(
            &handler,
            platform_employee(),
            create(
                &format!("typed-{hook_type}-{run_id}"),
                hook_type,
                transport(),
            ),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(&error, HookConfigError::InvalidArgument(reason) if reason.contains("unknown hook_type")),
            "{error:?}"
        );
    }

    let mut reserved = transport();
    reserved
        .headers
        .insert("Flare-Signature".into(), "header-value".into());
    let error = run(
        &handler,
        platform_employee(),
        create(&format!("reserved-{run_id}"), "pre_send", reserved),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(error, HookConfigError::InvalidArgument(_)),
        "{error:?}"
    );
    assert!(!error.to_string().contains("header-value"), "{error:?}");

    let local = HookTransportRequest {
        kind: "local".into(),
        timeout_ms: 1000,
        ..Default::default()
    };
    let error = run(
        &handler,
        platform_employee(),
        create(&format!("local-{run_id}"), "pre_send", local),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(error, HookConfigError::InvalidArgument(_)),
        "{error:?}"
    );

    let rows = repository.list(None, None, false).await.unwrap();
    assert!(
        rows.iter().all(|row| !row.item.name.contains(&run_id)),
        "a rejected hook was written"
    );
}

/// 平台 Hook：用平台写码建，按请求写 `order` 和 `required`，app_id 是 NULL，版本记在空串范围；应用
/// 的员工改不了、删不了；列表里各看各的。
#[tokio::test]
#[ignore = "requires FLARE_CORE_APP_TEST_DATABASE_URL pointing at a database initialised with initial/schema.sql"]
async fn platform_hooks_are_written_with_the_platform_code() {
    let repository = repository().await;
    let handler = handler(&repository);
    let run_id = suffix();
    let app = format!("tp{run_id}");
    let _cleanup = cleanup(&app);
    let name = format!("platform-{run_id}");
    let secret = format!("platform-secret-{run_id}");
    let mut command = create(
        &name,
        "pre_send",
        webhook_transport("https://hooks.example.com/p", &secret),
    );
    if let HookConfigCommand::Create(create) = &mut command {
        create.order = 7;
    }
    run(&handler, platform_employee(), command).await.unwrap();
    let row = repository
        .get_by_name(None, "pre_send", &name)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.app_id, None);
    assert_eq!(row.item.order, 7);
    assert!(!row.item.require_success);
    assert!(signed_with(&row, &secret));
    assert!(scope_version(&repository, "").await > 0);
    let hook_id = row.id.to_string();

    for command in [set_status(&hook_id, false), delete(&hook_id)] {
        let error = run(&handler, employee(&app), command).await.unwrap_err();
        assert!(
            matches!(error, HookConfigError::PermissionDenied(_)),
            "{error:?}"
        );
    }
    let listed = repository.list(Some(&app), None, false).await.unwrap();
    assert!(listed.iter().all(|config| config.id != row.id));

    run(&handler, platform_employee(), delete(&hook_id))
        .await
        .unwrap();
}

/// 应用 Hook 要出站校验和出网开关，这些没有之前建不出来，什么也不写。
#[tokio::test]
#[ignore = "requires FLARE_CORE_APP_TEST_DATABASE_URL pointing at a database initialised with initial/schema.sql"]
async fn application_hooks_cannot_be_created_yet() {
    let repository = repository().await;
    let handler = handler(&repository);
    let run_id = suffix();
    let app = format!("ta{run_id}");
    let _cleanup = cleanup(&app);
    let error = run(
        &handler,
        employee(&app),
        create(
            &format!("hook-{run_id}"),
            "pre_send",
            webhook_transport("https://hooks.example.com/a", ""),
        ),
    )
    .await
    .unwrap_err();
    assert!(
        matches!(&error, HookConfigError::FailedPrecondition(reason) if reason.contains("application hooks")),
        "{error:?}"
    );
    assert!(
        repository
            .list(Some(app.as_str()), None, false)
            .await
            .unwrap()
            .is_empty()
    );
}

/// 应用不能占用平台行（停用的也算）和部署摘要里的 Hook 的名字。
#[tokio::test]
#[ignore = "requires FLARE_CORE_APP_TEST_DATABASE_URL pointing at a database initialised with initial/schema.sql"]
async fn applications_cannot_take_platform_or_deployment_names() {
    let repository = repository().await;
    let handler = handler(&repository);
    let pool = repository.connection_pool();
    let run_id = suffix();
    let app = format!("tn{run_id}");
    let _cleanup = cleanup(&app);
    let platform_name = format!("platform-{run_id}");
    let deployment_name = format!("deployment-{run_id}");

    sqlx::query(
        "INSERT INTO hook_configs (app_id, hook_type, name, enabled, transport_config)
         VALUES (NULL, 'pre_send', $1, FALSE, '{\"type\":\"webhook\",\"endpoint\":\"https://e\"}')",
    )
    .bind(&platform_name)
    .execute(pool.as_ref())
    .await
    .unwrap();
    sqlx::query("INSERT INTO hook_deployment_summary (service, hooks) VALUES ($1, $2)")
        .bind(&app)
        .bind(serde_json::json!([{"hook_type": "pre_send", "name": deployment_name}]))
        .execute(pool.as_ref())
        .await
        .unwrap();

    let hook_id = seed(
        &repository,
        &app,
        &format!("own-{run_id}"),
        "https://hooks.example.com/n",
        None,
    )
    .await;
    for name in [&platform_name, &deployment_name] {
        let command = HookConfigCommand::Update(UpdateHookConfig {
            hook_id: hook_id.clone(),
            name: Some(name.clone()),
            ..Default::default()
        });
        let error = run(&handler, employee(&app), command).await.unwrap_err();
        assert!(
            matches!(error, HookConfigError::AlreadyExists(_)),
            "{error:?}"
        );
    }

    sqlx::query("DELETE FROM hook_configs WHERE app_id IS NULL AND name = $1")
        .bind(&platform_name)
        .execute(pool.as_ref())
        .await
        .unwrap();
}
