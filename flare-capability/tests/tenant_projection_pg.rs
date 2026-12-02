//! 租户投影的真库校验：写 `tenants` 表的幂等 SQL、`GetVersions` 与网关侧 `PgTenantRuntimeSource` 读回。
//!
//! 需要 `FLARE_CORE_TENANT_TEST_DATABASE_URL`（一个已用 `initial/schema.sql` 初始化的库）。用例标了
//! `#[ignore]`：默认的 `cargo test` 只记为 ignored，`-- --ignored` 显式运行时变量必须已设置，
//! 否则直接失败。用法：
//!
//! ```bash
//! FLARE_ALLOW_DEV_RESET=1 FLARE_CORE_INITIAL_DATABASE=flare_d0_check make dev-reset   # 其余变量见 scripts/dev_reset_db.sh
//! FLARE_CORE_TENANT_TEST_DATABASE_URL=postgres://flare:flare123@localhost:25432/flare_d0_check \
//!   cargo test -p flare-capability --test tenant_projection_pg -- --ignored
//! ```

use std::sync::Arc;

use flare_capability::domain::aggregate::TenantProjectionRecord;
use flare_capability::domain::write_repo::TenantProjectionRepository;
use flare_capability::infrastructure::postgres_write::tenant_projection::PostgresTenantProjectionRepository;
use flare_grpc_proto::control::TenantStatus as ProtoStatus;
use flare_grpc_proto::control::{CoreQuota, TenantProjectionUpsert, TenantQuota as ProtoQuota};
use flare_im_core_contracts::domain::tenant::TenantStatus;
use flare_im_core_service_kit::tenant_runtime::{PgTenantRuntimeSource, TenantRuntimeSource};
use sqlx::postgres::PgPoolOptions;

const ENV_DATABASE_URL: &str = "FLARE_CORE_TENANT_TEST_DATABASE_URL";

async fn pool() -> sqlx::PgPool {
    let url = std::env::var(ENV_DATABASE_URL).unwrap_or_else(|_| {
        panic!("set {ENV_DATABASE_URL} to a database initialised with initial/schema.sql")
    });
    PgPoolOptions::new()
        .max_connections(2)
        .connect(&url)
        .await
        .expect("connect tenant test database")
}

fn upsert(
    tenant: &str,
    status: ProtoStatus,
    version: u64,
    send_qps: u32,
) -> TenantProjectionRecord {
    TenantProjectionRecord::try_from(&TenantProjectionUpsert {
        organization_id: Default::default(),
        im_tenant_id: tenant.to_string(),
        name: format!("tenant {tenant}"),
        status: status as i32,
        quota: Some(ProtoQuota {
            max_users: 10,
            max_groups: 0,
            max_group_members: 0,
            core: Some(CoreQuota {
                send_qps,
                sync_pull_qps: send_qps / 2,
                max_online_devices_per_user: 0,
            }),
        }),
        settings_json: br#"{"locale":"zh-CN"}"#.to_vec(),
        version,
    })
    .unwrap()
}

#[tokio::test]
#[ignore = "requires FLARE_CORE_TENANT_TEST_DATABASE_URL pointing at a database initialised with initial/schema.sql"]
async fn projection_round_trips_through_postgres() {
    let pool = pool().await;
    // 租户 ID 上限 32 字符：取 uuid 的前 12 个十六进制位即可唯一。
    let tenant = format!("t{}", &uuid::Uuid::new_v4().simple().to_string()[..12]);
    let repo = PostgresTenantProjectionRepository::new(Arc::new(pool.clone()));
    let source = PgTenantRuntimeSource::new(pool.clone());

    // 未投影：读回 None。
    assert!(source.load(&tenant).await.unwrap().is_none());

    // 首次投影生效。
    let first = repo
        .upsert_if_newer(&upsert(&tenant, ProtoStatus::Active, 5, 40))
        .await
        .unwrap();
    assert!(first.accepted);
    assert_eq!(first.current_version, 5);

    let snapshot = source.load(&tenant).await.unwrap().expect("projected row");
    assert_eq!(snapshot.status, TenantStatus::Active);
    assert_eq!(snapshot.version, 5);
    assert_eq!(snapshot.quota.max_users, 10);
    assert_eq!(snapshot.quota.core.send_qps, 40);
    assert_eq!(snapshot.quota.core.sync_pull_qps, 20);

    // 同版本 / 旧版本：丢弃，行不变。
    for stale in [5, 4] {
        let ack = repo
            .upsert_if_newer(&upsert(&tenant, ProtoStatus::Suspended, stale, 1))
            .await
            .unwrap();
        assert!(!ack.accepted, "version {stale} must be ignored");
        assert_eq!(ack.current_version, 5);
    }
    let unchanged = source.load(&tenant).await.unwrap().unwrap();
    assert_eq!(unchanged.status, TenantStatus::Active);
    assert_eq!(unchanged.quota.core.send_qps, 40);

    // 更高版本：状态与配额都换掉，config 透传。
    let newer = repo
        .upsert_if_newer(&upsert(&tenant, ProtoStatus::Suspended, 6, 7))
        .await
        .unwrap();
    assert!(newer.accepted);
    let suspended = source.load(&tenant).await.unwrap().unwrap();
    assert_eq!(suspended.status, TenantStatus::Suspended);
    assert_eq!(suspended.version, 6);
    assert_eq!(suspended.quota.core.send_qps, 7);
    assert!(!suspended.status.admits_connections());

    let (config, projected_at): (serde_json::Value, Option<chrono::DateTime<chrono::Utc>>) =
        sqlx::query_as("SELECT config, projected_at FROM tenants WHERE tenant_id = $1")
            .bind(&tenant)
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(config["locale"], "zh-CN");
    assert!(projected_at.is_some());

    // GetVersions：按 id 过滤与全量都含它。
    let filtered = repo.versions(std::slice::from_ref(&tenant)).await.unwrap();
    assert_eq!(filtered, vec![(tenant.clone(), 6)]);
    let all = repo.versions(&[]).await.unwrap();
    assert!(all.iter().any(|(id, v)| id == &tenant && *v == 6));

    sqlx::query("DELETE FROM tenants WHERE tenant_id = $1")
        .bind(&tenant)
        .execute(&pool)
        .await
        .unwrap();
}
