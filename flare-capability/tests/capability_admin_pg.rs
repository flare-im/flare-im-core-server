//! 管理员只读数据源的真库校验：应用运行时投影读回与应用能力开关列表。
//!
//! 需要 `FLARE_CORE_APP_TEST_DATABASE_URL`（已建 `apps` 与 `capability_app_switches` 的库，
//! 例如用 `initial/schema.sql` 初始化）。用例标了 `#[ignore]`：默认的 `cargo test` 只记为 ignored，
//! `-- --ignored` 显式运行时变量必须已设置，否则直接失败。用例只写随机应用，结束时删除。

use std::sync::Arc;

use flare_capability::domain::aggregate::AppProjectionRecord;
use flare_capability::domain::ports::capability::CapabilityPolicyBackend;
use flare_capability::domain::read_repo::AppRuntimeReader;
use flare_capability::domain::write_repo::AppProjectionRepository;
use flare_capability::infrastructure::postgres_read::capability_policy::PostgresCapabilityPolicy;
use flare_capability::infrastructure::postgres_write::app_projection::PostgresAppProjectionRepository;
use flare_grpc_proto::control::AppStatus as ProtoStatus;
use flare_grpc_proto::control::{CoreQuota, AppProjectionUpsert, AppQuota as ProtoQuota};
use flare_im_core_contracts::domain::app::AppStatus;
use sqlx::postgres::PgPoolOptions;

const ENV_DATABASE_URL: &str = "FLARE_CORE_APP_TEST_DATABASE_URL";

fn app() -> String {
    format!("t{}", &uuid::Uuid::new_v4().simple().to_string()[..12])
}

#[tokio::test]
#[ignore = "requires FLARE_CORE_APP_TEST_DATABASE_URL pointing at a database initialised with initial/schema.sql"]
async fn app_runtime_and_switches_read_back_per_app() {
    let url = std::env::var(ENV_DATABASE_URL).unwrap_or_else(|_| {
        panic!("set {ENV_DATABASE_URL} to a database initialised with initial/schema.sql")
    });
    let pool = Arc::new(
        PgPoolOptions::new()
            .max_connections(2)
            .connect(&url)
            .await
            .expect("connect app test database"),
    );
    let (app_a, app_b) = (app(), app());
    let projection = PostgresAppProjectionRepository::new(Arc::clone(&pool));
    let policy = PostgresCapabilityPolicy::new(Arc::clone(&pool));

    assert!(
        projection
            .app_runtime(&app_a)
            .await
            .unwrap()
            .is_none()
    );

    let record = AppProjectionRecord::try_from(&AppProjectionUpsert {
        organization_id: Default::default(),
        app_id: app_a.clone(),
        name: "App A".to_string(),
        status: ProtoStatus::Suspended as i32,
        quota: Some(ProtoQuota {
            max_users: 10,
            max_groups: 0,
            max_group_members: 0,
            core: Some(CoreQuota {
                send_qps: 7,
                sync_pull_qps: 0,
                max_online_devices_per_user: 2,
            }),
        }),
        settings_json: br#"{"locale":"zh-CN"}"#.to_vec(),
        version: 5,
    })
    .unwrap();
    assert!(projection.upsert_if_newer(&record).await.unwrap().accepted);

    let view = projection.app_runtime(&app_a).await.unwrap().unwrap();
    assert_eq!(view.app_id, app_a);
    assert_eq!(view.name, "App A");
    assert_eq!(view.status, AppStatus::Suspended);
    assert_eq!(view.version, 5);
    assert_eq!(view.quota.core.send_qps, 7);
    assert_eq!(view.quota.core.max_online_devices_per_user, 2);
    let settings: serde_json::Value = serde_json::from_str(&view.settings_json).unwrap();
    assert_eq!(settings["locale"], "zh-CN");
    assert!(view.projected_at.is_some());
    // 别的应用读不到这一行。
    assert!(
        projection
            .app_runtime(&app_b)
            .await
            .unwrap()
            .is_none()
    );

    policy
        .set_app_capability(&app_a, "example.poll", true)
        .await
        .unwrap();
    policy
        .set_app_capability(&app_a, "ai.summary", false)
        .await
        .unwrap();
    policy
        .set_app_capability(&app_b, "plugin.example", true)
        .await
        .unwrap();
    let switches = policy.list_app_switches(&app_a).await.unwrap();
    let rows: Vec<_> = switches
        .iter()
        .map(|s| (s.app_id.as_str(), s.capability_id.as_str(), s.enabled))
        .collect();
    assert_eq!(
        rows,
        vec![
            (app_a.as_str(), "ai.summary", false),
            (app_a.as_str(), "example.poll", true)
        ]
    );
    assert!(switches.iter().all(|s| s.updated_at.is_some()));
    assert_eq!(
        policy.list_app_switches(&app_b).await.unwrap().len(),
        1
    );
    assert!(
        policy
            .list_app_switches(&app())
            .await
            .unwrap()
            .is_empty()
    );

    for app in [&app_a, &app_b] {
        sqlx::query("DELETE FROM capability_app_switches WHERE app_id = $1")
            .bind(app)
            .execute(&*pool)
            .await
            .unwrap();
        sqlx::query("DELETE FROM apps WHERE app_id = $1")
            .bind(app)
            .execute(&*pool)
            .await
            .unwrap();
    }
}

/// On PostgreSQL: one `<pluginId>.*` app switch that is off stops every operation of
/// the plugin and nothing else; an operation switch that is on does not lift it.
#[tokio::test]
#[ignore = "requires FLARE_CORE_APP_TEST_DATABASE_URL pointing at a database initialised with initial/schema.sql"]
async fn a_plugin_prefix_switch_stops_all_its_operations() {
    let url = std::env::var(ENV_DATABASE_URL).unwrap_or_else(|_| {
        panic!("set {ENV_DATABASE_URL} to a database initialised with initial/schema.sql")
    });
    let pool = Arc::new(
        PgPoolOptions::new()
            .max_connections(2)
            .connect(&url)
            .await
            .expect("connect app test database"),
    );
    let (app_a, app_b) = (app(), app());
    let policy = PostgresCapabilityPolicy::new(Arc::clone(&pool));
    assert!(
        policy
            .ensure_not_suspended(&app_a, "example.poll.vote")
            .await
            .is_ok()
    );
    policy
        .set_app_capability(&app_a, "example.poll.*", false)
        .await
        .unwrap();
    policy
        .set_app_capability(&app_a, "example.poll.vote", true)
        .await
        .unwrap();
    policy
        .set_app_capability(&app_b, ".*", false)
        .await
        .unwrap();
    for stopped in [
        "example.poll.vote",
        "example.poll.create",
        "example.poll.a.b",
    ] {
        assert!(
            policy
                .ensure_not_suspended(&app_a, stopped)
                .await
                .is_err(),
            "{stopped}"
        );
    }
    for open in [
        "example.pollster.vote",
        "example.poll",
        "example.other.vote",
    ] {
        assert!(
            policy.ensure_not_suspended(&app_a, open).await.is_ok(),
            "{open}"
        );
    }
    assert!(
        policy
            .ensure_not_suspended(&app_b, "example.poll.vote")
            .await
            .is_ok(),
        "another app, and `.*` is no prefix switch"
    );
    policy
        .set_app_capability(&app_a, "example.poll.*", true)
        .await
        .unwrap();
    assert!(
        policy
            .ensure_not_suspended(&app_a, "example.poll.create")
            .await
            .is_ok()
    );
    for app in [&app_a, &app_b] {
        sqlx::query("DELETE FROM capability_app_switches WHERE app_id = $1")
            .bind(app)
            .execute(&*pool)
            .await
            .unwrap();
    }
}
