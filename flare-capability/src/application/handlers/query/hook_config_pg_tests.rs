//! 真库：`hook_executions` 里的执行证据（Ingest 写入，这里用同样的语句造行），统计与执行记录经
//! [`HookConfigQueryHandler`] 读回，按员工的应用与 Hook 限定，计数按采样权重加权；保留期清理分批删
//! 最旧的行。
//!
//! 需要 `FLARE_CORE_APP_TEST_DATABASE_URL`（用 `initial/schema.sql` 初始化的库）。用例标了
//! `#[ignore]`：默认的 `cargo test` 只记为 ignored，`-- --ignored` 显式运行时变量必须已设置，否则直接
//! 失败。只写随机应用与随机名的行，结束时（含断言失败的 unwind）删除；保留期用例把自己的行写在
//! 2000 年，截止时间取 2001 年，删不到别人的行。

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use flare_im_core_hooks::hooks::execution::{
    HOOK_TIMEOUT_CODE, HookExecutionOutcome, HookExecutionRecord,
};
use flare_im_server_runtime::auth::management::permission::HOOKS_READ;
use sqlx::PgPool;

use super::HookConfigQueryHandler;
use crate::application::queries::hook_config::{GetHookStatistics, ListHookExecutions};
use crate::domain::aggregate::{
    HOOK_CIRCUIT_OPEN_CODE, HookConfigError, HookConfigItem, HookExecutionFilter,
    HookExecutionScope, HookExecutionStatistics, HookExecutionTimeRange, HookScopeGrant,
    HookSelectorConfig, HookTransportConfig, StoredHookExecution,
};
use crate::domain::read_repo::HookExecutionRepository;
use crate::infrastructure::postgres_read::hook_executions::PostgresHookExecutionRepository;
use crate::infrastructure::postgres_write::hook_config::PostgresHookConfigRepository;

const ENV_DATABASE_URL: &str = "FLARE_CORE_APP_TEST_DATABASE_URL";

fn database_url() -> String {
    std::env::var(ENV_DATABASE_URL).unwrap_or_else(|_| {
        panic!("set {ENV_DATABASE_URL} to a database initialised with initial/schema.sql")
    })
}

fn run_id() -> String {
    uuid::Uuid::new_v4().simple().to_string()[..12].to_string()
}

/// 删掉本用例应用的执行记录与本用例名字的 Hook 配置；`Drop` 里不能 await，另起线程与运行时。
struct RowCleanup {
    url: String,
    apps: Vec<String>,
    name_pattern: Option<String>,
}

impl Drop for RowCleanup {
    fn drop(&mut self) {
        let url = self.url.clone();
        let apps = self.apps.clone();
        let pattern = self.name_pattern.clone();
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
                sqlx::query("DELETE FROM hook_executions WHERE app_id = ANY($1)")
                    .bind(&apps)
                    .execute(&pool)
                    .await
                    .map_err(|e| e.to_string())?;
                if let Some(pattern) = pattern {
                    sqlx::query("DELETE FROM hook_configs WHERE name LIKE $1")
                        .bind(&pattern)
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
            eprintln!("hook execution test rows were not cleaned up: {outcome:?}");
        }
    }
}

async fn pool(url: &str) -> Arc<PgPool> {
    Arc::new(
        sqlx::postgres::PgPoolOptions::new()
            .max_connections(4)
            .connect(url)
            .await
            .unwrap(),
    )
}

fn record(
    app: &str,
    name: &str,
    outcome: HookExecutionOutcome,
    latency_ms: u64,
    weight: u32,
    executed_at: SystemTime,
    message_id: &str,
) -> HookExecutionRecord {
    HookExecutionRecord {
        execution_id: uuid::Uuid::new_v4().to_string(),
        app_id: app.into(),
        hook_id: format!("pre_send:{name}"),
        hook_type: "pre_send".into(),
        hook_name: name.into(),
        message_id: Some(message_id.into()),
        request_id: Some("req-r75a".into()),
        trace_id: None,
        outcome,
        latency: Duration::from_millis(latency_ms),
        executed_at,
        sample_weight: weight,
    }
}

/// 造行：与 Ingest 写的列相同。写入路径本身在 `flare-message-ingest`。
async fn insert(pool: &PgPool, records: &[HookExecutionRecord]) -> u64 {
    let mut written = 0;
    for record in records {
        written += sqlx::query(
            "INSERT INTO hook_executions (
                 execution_id, hook_id, hook_name, hook_type, app_id, message_id, request_id,
                 trace_id, success, latency_ms, error_code, error_message, executed_at,
                 sample_weight)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
             ON CONFLICT (execution_id) DO NOTHING",
        )
        .bind(&record.execution_id)
        .bind(record.hook_id())
        .bind(&record.hook_name)
        .bind(&record.hook_type)
        .bind(&record.app_id)
        .bind(&record.message_id)
        .bind(&record.request_id)
        .bind(&record.trace_id)
        .bind(record.outcome.answered())
        .bind(record.latency_ms())
        .bind(record.outcome.error_code())
        .bind(record.outcome.error_message())
        .bind(chrono::DateTime::<chrono::Utc>::from(record.executed_at))
        .bind(i32::try_from(record.sample_weight).unwrap())
        .execute(pool)
        .await
        .unwrap()
        .rows_affected();
    }
    written
}

fn scope(app: &str, name: &str) -> HookExecutionScope {
    HookExecutionScope {
        app_id: Some(app.into()),
        hook_type: "pre_send".into(),
        hook_name: name.into(),
        hook_id: format!("pre_send:{name}"),
    }
}

/// 统计按应用与 Hook 限定、按 `sample_weight` 加权（失败、拒绝、成功、熔断短路
/// 各自计数，耗时不含熔断短路，p99 加权）；查询从新到旧、按消息号与只看成功过滤；别的应用同名
/// Hook 的行不进统计也查不到。
#[tokio::test]
#[ignore = "requires FLARE_CORE_APP_TEST_DATABASE_URL pointing at a database initialised with initial/schema.sql"]
async fn the_repository_reads_weighted_app_scoped_statistics() {
    let url = database_url();
    let run = run_id();
    let (app, other) = (format!("r75a-{run}"), format!("r75a-o-{run}"));
    let _cleanup = RowCleanup {
        url: url.clone(),
        apps: vec![app.clone(), other.clone()],
        name_pattern: None,
    };
    let pool = pool(&url).await;
    let repository = PostgresHookExecutionRepository::new(Arc::clone(&pool));
    let base = SystemTime::now() - Duration::from_secs(60);
    let at = |seconds: u64| base + Duration::from_secs(seconds);
    let rejected = HookExecutionOutcome::Rejected {
        reason: "SPAM".into(),
    };
    let records = vec![
        record(
            &app,
            "dlp",
            HookExecutionOutcome::TimedOut,
            100,
            1,
            at(1),
            "m1",
        ),
        record(
            &app,
            "dlp",
            HookExecutionOutcome::TimedOut,
            200,
            1,
            at(2),
            "m2",
        ),
        record(
            &app,
            "dlp",
            HookExecutionOutcome::TimedOut,
            300,
            1,
            at(3),
            "m3",
        ),
        record(
            &app,
            "dlp",
            HookExecutionOutcome::Allowed,
            10,
            10,
            at(4),
            "m4",
        ),
        record(
            &app,
            "dlp",
            HookExecutionOutcome::Allowed,
            10,
            10,
            at(5),
            "m5",
        ),
        record(&app, "dlp", rejected, 20, 1, at(6), "m6"),
        record(
            &app,
            "dlp",
            HookExecutionOutcome::CircuitOpen,
            0,
            10,
            at(7),
            "m7",
        ),
        record(
            &app,
            "other-hook",
            HookExecutionOutcome::TimedOut,
            900,
            1,
            at(8),
            "m8",
        ),
        record(
            &other,
            "dlp",
            HookExecutionOutcome::TimedOut,
            900,
            1,
            at(9),
            "m9",
        ),
    ];
    assert_eq!(insert(&pool, &records).await, 9);
    // 同一批重放（写入任务不会这样做，主键冲突只跳过）不产生重复行。
    assert_eq!(insert(&pool, &records[..2]).await, 0);

    let range = HookExecutionTimeRange {
        from: base,
        to: SystemTime::now() + Duration::from_secs(1),
    };
    let stats = repository
        .statistics(&scope(&app, "dlp"), &range)
        .await
        .unwrap();
    assert_eq!(stats.total_executions, 34);
    assert_eq!(stats.success_count, 21, "allowed 20 + rejected 1");
    assert_eq!(stats.failure_count, 13, "timeouts 3 + circuit open 10");
    assert_eq!(stats.circuit_open_count, 10);
    assert_eq!(
        stats.error_count_by_code,
        HashMap::from([
            (HOOK_TIMEOUT_CODE.to_string(), 3),
            (HOOK_CIRCUIT_OPEN_CODE.to_string(), 10),
        ])
    );
    // (100 + 200 + 300 + 10*10*2 + 20) / (3 + 20 + 1)
    assert!(
        (stats.avg_latency_ms - 820.0 / 24.0).abs() < 1e-9,
        "{stats:?}"
    );
    assert_eq!(stats.p99_latency_ms, 300.0);

    // 时间范围之外的不计。
    let early = HookExecutionTimeRange {
        from: base,
        to: at(3),
    };
    let stats = repository
        .statistics(&scope(&app, "dlp"), &early)
        .await
        .unwrap();
    assert_eq!(stats.total_executions, 2);

    let filter = |message_id: Option<&str>, success_only: bool, limit: u32| HookExecutionFilter {
        scope: scope(&app, "dlp"),
        range,
        message_id: message_id.map(str::to_string),
        success_only,
        limit,
    };
    let newest = repository.query(&filter(None, false, 3)).await.unwrap();
    let messages: Vec<_> = newest
        .iter()
        .map(|e| e.message_id.clone().unwrap())
        .collect();
    assert_eq!(messages, ["m7", "m6", "m5"]);
    assert_eq!(
        newest[0].error_code.as_deref(),
        Some(HOOK_CIRCUIT_OPEN_CODE)
    );
    assert_eq!(newest[0].sample_weight, 10);
    assert_eq!(newest[1].error_code.as_deref(), Some("HOOK_REJECTED"));
    assert_eq!(newest[1].error_message.as_deref(), Some("SPAM"));
    assert!(newest[1].success);
    let successes = repository.query(&filter(None, true, 100)).await.unwrap();
    assert_eq!(successes.len(), 3);
    assert!(successes.iter().all(|e| e.success));
    let one = repository
        .query(&filter(Some("m2"), false, 100))
        .await
        .unwrap();
    assert_eq!(one.len(), 1);
    assert_eq!(one[0].latency_ms, Some(200));
    // 别的应用的同名 Hook 不出现。
    assert!(
        repository
            .query(&filter(Some("m9"), false, 100))
            .await
            .unwrap()
            .is_empty()
    );
    let other_stats = repository
        .statistics(&scope(&other, "dlp"), &range)
        .await
        .unwrap();
    assert_eq!(other_stats.total_executions, 1);
}

/// 保留期清理按执行时间从旧到新分批删，只删早于截止时间的行。
#[tokio::test]
#[ignore = "requires FLARE_CORE_APP_TEST_DATABASE_URL pointing at a database initialised with initial/schema.sql"]
async fn the_retention_sweep_deletes_only_expired_rows_in_batches() {
    let url = database_url();
    let run = run_id();
    let app = format!("r75a-ret-{run}");
    let _cleanup = RowCleanup {
        url: url.clone(),
        apps: vec![app.clone()],
        name_pattern: None,
    };
    let pool = pool(&url).await;
    let repository = PostgresHookExecutionRepository::new(Arc::clone(&pool));
    let year_2000 = SystemTime::UNIX_EPOCH + Duration::from_secs(946_684_800);
    let mut records: Vec<_> = (0..20)
        .map(|i| {
            record(
                &app,
                "dlp",
                HookExecutionOutcome::TimedOut,
                1,
                1,
                year_2000 + Duration::from_secs(i),
                &format!("old-{i:02}"),
            )
        })
        .collect();
    records.push(record(
        &app,
        "dlp",
        HookExecutionOutcome::TimedOut,
        1,
        1,
        SystemTime::now(),
        "fresh",
    ));
    insert(&pool, &records).await;
    let cutoff = year_2000 + Duration::from_secs(366 * 86_400);
    // 一批至多 limit 行：修复前删除写成 `IN (SELECT .. LIMIT .. FOR UPDATE)`，规划器做成每个外层行
    // 重扫一次的半连接，一条语句删光了全部过期行。
    assert_eq!(
        repository.delete_executed_before(cutoff, 2).await.unwrap(),
        2
    );
    let left: Vec<String> = sqlx::query_scalar(
        "SELECT message_id FROM hook_executions WHERE app_id = $1 ORDER BY executed_at",
    )
    .bind(&app)
    .fetch_all(pool.as_ref())
    .await
    .unwrap();
    assert_eq!(left.len(), 19);
    assert_eq!(left[..2], ["old-02", "old-03"], "oldest first");
    assert_eq!(left.last().map(String::as_str), Some("fresh"));
    assert_eq!(
        repository.delete_executed_before(cutoff, 5).await.unwrap(),
        5
    );
    assert_eq!(
        repository
            .delete_executed_before(cutoff, 100)
            .await
            .unwrap(),
        13
    );
    assert_eq!(
        repository.delete_executed_before(cutoff, 10).await.unwrap(),
        0
    );
    let left: i64 = sqlx::query_scalar("SELECT count(*) FROM hook_executions WHERE app_id = $1")
        .bind(&app)
        .fetch_one(pool.as_ref())
        .await
        .unwrap();
    assert_eq!(left, 1);
}

fn employee(app: &str) -> HookScopeGrant {
    HookScopeGrant {
        app_id: app.into(),
        platform: false,
        permission: Some(HOOKS_READ.into()),
    }
}

/// 应用 Hook 经命令建不出来（H3），直接写行。
async fn seed(
    repository: &PostgresHookConfigRepository,
    app: &str,
    name: &str,
    endpoint: &str,
) -> String {
    let item = HookConfigItem {
        name: name.into(),
        description: None,
        enabled: true,
        order: 900,
        timeout_ms: 2000,
        require_success: true,
        selector: HookSelectorConfig {
            apps: vec![app.into()],
            ..Default::default()
        },
        transport: HookTransportConfig::Webhook {
            endpoint: endpoint.into(),
            secret: None,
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

async fn statistics(
    queries: &HookConfigQueryHandler,
    app: &str,
    hook_id: &str,
    end_ms: Option<i64>,
) -> Result<HookExecutionStatistics, HookConfigError> {
    queries
        .statistics(GetHookStatistics {
            grant: employee(app),
            hook_id: hook_id.into(),
            start_ms: None,
            end_ms,
        })
        .await
}

async fn executions(
    queries: &HookConfigQueryHandler,
    app: &str,
    hook_id: &str,
    end_ms: Option<i64>,
    limit: i32,
) -> Result<(Vec<StoredHookExecution>, bool), HookConfigError> {
    queries
        .executions(ListHookExecutions {
            grant: employee(app),
            hook_id: hook_id.into(),
            start_ms: Some(0),
            end_ms,
            message_id: None,
            success_only: false,
            limit,
        })
        .await
}

/// 两个应用各登记一条同名 PreSend Hook，执行记录写在各自名下；员工读到的统计与执行记录只是本应用
/// 这条 Hook 的，读别的应用的 Hook 被拒。
#[tokio::test]
#[ignore = "requires FLARE_CORE_APP_TEST_DATABASE_URL pointing at a database initialised with initial/schema.sql"]
async fn staff_read_the_recorded_executions_of_their_own_app() {
    let url = database_url();
    let run = run_id();
    let (app_a, app_b) = (format!("r75a-a{run}"), format!("r75a-b{run}"));
    let name = format!("r75a-dlp-{run}");
    let _cleanup = RowCleanup {
        url: url.clone(),
        apps: vec![app_a.clone(), app_b.clone()],
        name_pattern: Some(format!("r75a-%{run}")),
    };
    let config_repository = Arc::new(PostgresHookConfigRepository::new(&url).await.unwrap());
    let pool = config_repository.connection_pool();
    let execution_repository: Arc<dyn HookExecutionRepository> =
        Arc::new(PostgresHookExecutionRepository::new(Arc::clone(&pool)));
    let queries =
        HookConfigQueryHandler::new(config_repository.clone(), Arc::clone(&execution_repository));

    let hook_a = seed(
        &config_repository,
        &app_a,
        &name,
        "https://a.example.com/hook",
    )
    .await;
    let hook_b = seed(
        &config_repository,
        &app_b,
        &name,
        "https://b.example.com/hook",
    )
    .await;

    let now = SystemTime::now();
    let a_failed = HookExecutionOutcome::Failed {
        code: "SERVICE_UNAVAILABLE",
    };
    // Ingest 记的 Hook 身份是行号。第四行属于先前删掉的同名 Hook（另一个行号）：重建的 Hook 不继承它。
    let of = |mut record: HookExecutionRecord, hook_id: &str| {
        record.hook_id = hook_id.to_string();
        record
    };
    insert(
        &pool,
        &[
            of(
                record(
                    &app_a,
                    &name,
                    HookExecutionOutcome::Allowed,
                    10,
                    1,
                    now,
                    &format!("{run}-a0"),
                ),
                &hook_a,
            ),
            of(
                record(&app_a, &name, a_failed, 20, 1, now, &format!("{run}-a1")),
                &hook_a,
            ),
            of(
                record(
                    &app_b,
                    &name,
                    HookExecutionOutcome::TimedOut,
                    30,
                    1,
                    now,
                    &format!("{run}-b0"),
                ),
                &hook_b,
            ),
            of(
                record(
                    &app_a,
                    &name,
                    HookExecutionOutcome::CircuitOpen,
                    0,
                    5,
                    now,
                    &format!("{run}-old"),
                ),
                &format!("{hook_a}0"),
            ),
        ],
    )
    .await;

    let stats = statistics(&queries, &app_a, &hook_a, None).await.unwrap();
    assert_eq!(stats.total_executions, 2);
    assert_eq!(stats.success_count, 1);
    assert_eq!(stats.failure_count, 1);
    assert_eq!(
        stats.circuit_open_count, 0,
        "the deleted predecessor's rows stay its own"
    );
    assert_eq!(
        stats.error_count_by_code,
        HashMap::from([("SERVICE_UNAVAILABLE".to_string(), 1)])
    );
    let (page, has_more) = executions(&queries, &app_a, &hook_a, None, 10)
        .await
        .unwrap();
    assert_eq!(page.len(), 2);
    assert!(!has_more);

    // 时间超出 9999 年末（换算时间戳会 panic 的值）：两个读用例都是无效参数。
    let huge = Some(9_000_000_000_000_000);
    let error = statistics(&queries, &app_a, &hook_a, huge)
        .await
        .unwrap_err();
    assert!(
        matches!(error, HookConfigError::InvalidArgument(_)),
        "{error:?}"
    );
    let error = executions(&queries, &app_a, &hook_a, huge, 10)
        .await
        .unwrap_err();
    assert!(
        matches!(error, HookConfigError::InvalidArgument(_)),
        "{error:?}"
    );

    // 员工读不到别的应用的 Hook。
    let error = statistics(&queries, &app_a, &hook_b, None)
        .await
        .unwrap_err();
    assert!(
        matches!(error, HookConfigError::PermissionDenied(_)),
        "{error:?}"
    );

    // 直接用领域查询核对：A 的行只在 A 名下。
    let rows = execution_repository
        .query(&HookExecutionFilter {
            scope: HookExecutionScope {
                app_id: Some(app_b.clone()),
                hook_type: "pre_send".into(),
                hook_name: name.clone(),
                hook_id: hook_b.clone(),
            },
            range: HookExecutionTimeRange {
                from: SystemTime::UNIX_EPOCH,
                to: SystemTime::now() + Duration::from_secs(1),
            },
            message_id: Some(format!("{run}-a0")),
            success_only: false,
            limit: 10,
        })
        .await
        .unwrap();
    assert!(rows.is_empty());
}
