//! 应用运行时缓存：网关 / ingest / sync 读取控制面投影（`apps`、`app_client_policy` 表）的
//! 唯一入口。
//!
//! - 进程内、按应用缓存 `{status, quota, version}` 快照与客户端策略；每张表每应用每个刷新周期
//!   （默认 1s）最多回源一次，同一应用的并发未命中合并为一次查询。
//! - 有界（默认 1024 个应用），超出按 LRU 淘汰；未知应用与回源失败同样按周期缓存，
//!   避免热路径反复打库。
//! - 回源是一张单行小表的点查，读整行与「只查版本」代价相同，所以直接以整行替代版本轮询。
//! - 没有配置数据库时为 `disabled`：所有查询返回 [`AppLookup::Unknown`]，由调用方按
//!   [`AppAccessPolicy`] 决定放行或拒绝；限流回落全局配置。
//! - 客户端策略与应用状态分开缓存：应用可以先有策略后有应用投影，策略读不到也不影响接入，
//!   只是这段时间报不出 serial。

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use flare_im_core_contracts::app::normalize_app_id;
use flare_im_core_contracts::domain::app::{
    AppClientPolicy, AppCoreQuota, AppQuota, AppRuntimeSnapshot, AppStatus, ClientBuildPolicy,
};
use moka::future::Cache;
use sqlx::postgres::PgPoolOptions;
use sqlx::{PgPool, Row};

/// 未知应用（本地没有投影）时的接入策略。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AppAccessPolicy {
    /// 放行：单应用 / 开发部署无需先推投影。
    #[default]
    Lenient,
    /// 拒绝：生产环境要求每个应用都先经控制面投影；回源失败同样拒绝（fail-closed）。
    Strict,
}

impl AppAccessPolicy {
    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "lenient" => Some(AppAccessPolicy::Lenient),
            "strict" => Some(AppAccessPolicy::Strict),
            _ => None,
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            AppAccessPolicy::Lenient => "lenient",
            AppAccessPolicy::Strict => "strict",
        }
    }

    /// 从环境变量读取；未设置返回 `None`，设置了但非法返回 `Err`。
    pub fn from_env(key: &str) -> Result<Option<Self>, String> {
        match std::env::var(key) {
            Ok(raw) if !raw.trim().is_empty() => Self::parse(&raw)
                .map(Some)
                .ok_or_else(|| format!("{key} must be `lenient` or `strict`, got `{raw}`")),
            _ => Ok(None),
        }
    }
}

/// 一次查询的结果。
#[derive(Debug, Clone)]
pub enum AppLookup {
    /// 本地有投影。
    Known(Arc<AppRuntimeSnapshot>),
    /// 本地没有这个应用的投影（或缓存未启用）。
    Unknown,
    /// 回源失败（数据库不可达等）；调用方按策略处理：宽松放行，严格拒绝。
    Unavailable,
}

impl AppLookup {
    pub fn snapshot(&self) -> Option<&AppRuntimeSnapshot> {
        match self {
            AppLookup::Known(snapshot) => Some(snapshot),
            _ => None,
        }
    }

    /// 是否允许建立连接：已知应用看状态，未知 / 不可用按策略。
    pub fn admits_connection(&self, policy: AppAccessPolicy) -> bool {
        match self {
            AppLookup::Known(snapshot) => snapshot.status.admits_connections(),
            AppLookup::Unknown | AppLookup::Unavailable => {
                matches!(policy, AppAccessPolicy::Lenient)
            }
        }
    }

    /// 核侧运行时配额；未知 / 不可用时全部为 0（回落全局配置）。
    pub fn core_quota(&self) -> AppCoreQuota {
        self.snapshot()
            .map(AppRuntimeSnapshot::core_quota)
            .unwrap_or_default()
    }
}

/// 回源接口：默认实现读 PostgreSQL `apps` 与 `app_client_policy` 表；测试可注入内存实现。
#[async_trait]
pub trait AppRuntimeSource: Send + Sync + 'static {
    async fn load(&self, app_id: &str) -> Result<Option<AppRuntimeSnapshot>, String>;

    /// 应用的客户端策略；没有这一行返回 `None`。
    async fn load_client_policy(&self, _app_id: &str) -> Result<Option<AppClientPolicy>, String> {
        Ok(None)
    }
}

/// PostgreSQL 回源：`SELECT status, quota, version FROM apps WHERE app_id = $1`。
pub struct PgAppRuntimeSource {
    pool: PgPool,
}

impl PgAppRuntimeSource {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }
}

#[async_trait]
impl AppRuntimeSource for PgAppRuntimeSource {
    async fn load(&self, app_id: &str) -> Result<Option<AppRuntimeSnapshot>, String> {
        let row =
            sqlx::query("SELECT status, quota::text AS quota, version FROM apps WHERE app_id = $1")
                .bind(app_id)
                .fetch_optional(&self.pool)
                .await
                .map_err(|e| format!("apps lookup failed: {e}"))?;

        let Some(row) = row else {
            return Ok(None);
        };
        let status_raw: String = row
            .try_get("status")
            .map_err(|e| format!("apps.status: {e}"))?;
        let quota_raw: Option<String> = row
            .try_get("quota")
            .map_err(|e| format!("apps.quota: {e}"))?;
        let version: i64 = row
            .try_get("version")
            .map_err(|e| format!("apps.version: {e}"))?;

        // 状态列受 CHECK 约束；万一出现未知值按「不可接入」处理，绝不因为解析失败而放行。
        let status = AppStatus::parse(&status_raw).unwrap_or_else(|| {
            tracing::warn!(app_id, status = %status_raw, "unknown apps.status; treating as suspended");
            AppStatus::Suspended
        });
        let quota = quota_raw
            .as_deref()
            .filter(|raw| !raw.trim().is_empty())
            .map(serde_json::from_str::<AppQuota>)
            .transpose()
            .unwrap_or_else(|e| {
                tracing::warn!(app_id, error = %e, "apps.quota is not the expected JSON shape; ignoring quota");
                None
            })
            .unwrap_or_default();

        Ok(Some(AppRuntimeSnapshot {
            app_id: app_id.to_string(),
            status,
            quota,
            version: u64::try_from(version).unwrap_or(0),
        }))
    }

    async fn load_client_policy(&self, app_id: &str) -> Result<Option<AppClientPolicy>, String> {
        let row = sqlx::query(
            "SELECT version, access_serial, release_generation, build_policies::text AS build_policies \
             FROM app_client_policy WHERE app_id = $1",
        )
        .bind(app_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| format!("app_client_policy lookup failed: {e}"))?;

        let Some(row) = row else {
            return Ok(None);
        };
        let column = |name: &'static str| {
            row.try_get::<i64, _>(name)
                .map(|value| u64::try_from(value).unwrap_or(0))
                .map_err(|e| format!("app_client_policy.{name}: {e}"))
        };
        let build_policies: String = row
            .try_get("build_policies")
            .map_err(|e| format!("app_client_policy.build_policies: {e}"))?;
        let build_policies =
            serde_json::from_str::<BTreeMap<String, ClientBuildPolicy>>(&build_policies)
                .map_err(|e| format!("app_client_policy.build_policies: {e}"))?;

        Ok(Some(AppClientPolicy {
            app_id: app_id.to_string(),
            version: column("version")?,
            access_serial: column("access_serial")?,
            release_generation: column("release_generation")?,
            build_policies,
        }))
    }
}

/// 缓存参数。
#[derive(Debug, Clone, Copy)]
pub struct AppRuntimeCacheOptions {
    /// 每应用回源的最小间隔（快照存活期）。
    pub refresh_interval: Duration,
    /// 缓存的应用数上限。
    pub capacity: u64,
}

impl Default for AppRuntimeCacheOptions {
    fn default() -> Self {
        Self {
            refresh_interval: Duration::from_secs(1),
            capacity: 1024,
        }
    }
}

struct Inner {
    source: Arc<dyn AppRuntimeSource>,
    cache: Cache<String, AppLookup>,
    client_policies: Cache<String, Option<Arc<AppClientPolicy>>>,
    kick_fence: Option<crate::app_kick_fence::AppKickFence>,
}

/// 进程内应用运行时缓存（`Clone` 共享同一份状态）。
#[derive(Clone)]
pub struct AppRuntimeCache {
    inner: Option<Arc<Inner>>,
}

impl AppRuntimeCache {
    /// 未配置数据库：永远返回 [`AppLookup::Unknown`]。
    pub fn disabled() -> Self {
        Self { inner: None }
    }

    pub fn from_pool(pool: PgPool) -> Self {
        Self::with_source_and_fence(
            Arc::new(PgAppRuntimeSource::new(pool.clone())),
            AppRuntimeCacheOptions::default(),
            Some(crate::app_kick_fence::AppKickFence::new(pool)),
        )
    }

    pub fn with_source(source: Arc<dyn AppRuntimeSource>, options: AppRuntimeCacheOptions) -> Self {
        Self::with_source_and_fence(source, options, None)
    }

    fn with_source_and_fence(
        source: Arc<dyn AppRuntimeSource>,
        options: AppRuntimeCacheOptions,
        kick_fence: Option<crate::app_kick_fence::AppKickFence>,
    ) -> Self {
        let capacity = options.capacity.max(1);
        let time_to_live = options.refresh_interval.max(Duration::from_millis(1));
        let cache = Cache::builder()
            .max_capacity(capacity)
            .time_to_live(time_to_live)
            .build();
        let client_policies = Cache::builder()
            .max_capacity(capacity)
            .time_to_live(time_to_live)
            .build();
        Self {
            inner: Some(Arc::new(Inner {
                source,
                cache,
                client_policies,
                kick_fence,
            })),
        }
    }

    /// 用连接串建一个小连接池（缓存每应用每秒最多一次点查，2 个连接足够）。
    pub async fn connect(database_url: &str, max_connections: u32) -> Result<Self, String> {
        let pool = PgPoolOptions::new()
            .max_connections(max_connections.max(1))
            .min_connections(0)
            .acquire_timeout(Duration::from_secs(5))
            .idle_timeout(Duration::from_secs(300))
            .connect(database_url)
            .await
            .map_err(|e| format!("app runtime postgres connect failed: {e}"))?;
        Ok(Self::from_pool(pool))
    }

    pub fn is_enabled(&self) -> bool {
        self.inner.is_some()
    }

    pub fn kick_fence(&self) -> Option<crate::app_kick_fence::AppKickFence> {
        self.inner.as_ref().and_then(|i| i.kick_fence.clone())
    }

    /// 查询应用快照；`app_id` 先按 [`normalize_app_id`] 归一（`""` / `"default"` → `"0"`）。
    pub async fn lookup(&self, app_id: &str) -> AppLookup {
        let Some(inner) = self.inner.as_ref() else {
            return AppLookup::Unknown;
        };
        let key = normalize_app_id(app_id);
        let source = Arc::clone(&inner.source);
        let load_key = key.clone();
        inner
            .cache
            .get_with(key, async move {
                match source.load(&load_key).await {
                    Ok(Some(snapshot)) => AppLookup::Known(Arc::new(snapshot)),
                    Ok(None) => AppLookup::Unknown,
                    Err(error) => {
                        tracing::warn!(app_id = %load_key, %error, "app runtime lookup failed");
                        AppLookup::Unavailable
                    }
                }
            })
            .await
    }

    /// 核侧运行时配额（未知 / 不可用 → 全 0）。
    pub async fn core_quota(&self, app_id: &str) -> AppCoreQuota {
        self.lookup(app_id).await.core_quota()
    }

    /// 应用的客户端策略；没有投影、缓存未启用或回源失败时为 `None`。回源失败同样按周期缓存。
    pub async fn client_policy(&self, app_id: &str) -> Option<Arc<AppClientPolicy>> {
        let inner = self.inner.as_ref()?;
        let key = normalize_app_id(app_id);
        let source = Arc::clone(&inner.source);
        let load_key = key.clone();
        inner
            .client_policies
            .get_with(key, async move {
                match source.load_client_policy(&load_key).await {
                    Ok(policy) => policy.map(Arc::new),
                    Err(error) => {
                        tracing::warn!(app_id = %load_key, %error, "client policy lookup failed");
                        None
                    }
                }
            })
            .await
    }

    /// 丢掉一个应用缓存的客户端策略，下次读回源。收到这个应用的策略变更通知（`flare.access` /
    /// `flare.release`）时调用，不必等缓存过期。
    pub async fn invalidate_client_policy(&self, app_id: &str) {
        if let Some(inner) = self.inner.as_ref() {
            inner
                .client_policies
                .invalidate(&normalize_app_id(app_id))
                .await;
        }
    }

    /// 应用已发布的接入清单 serial；读不到为 0（客户端据此不刷新）。
    pub async fn access_serial(&self, app_id: &str) -> u64 {
        self.client_policy(app_id)
            .await
            .map_or(0, |policy| policy.access_serial)
    }

    /// 让淘汰 / 过期立即生效（测试与诊断用）。
    pub async fn run_pending_tasks(&self) {
        if let Some(inner) = self.inner.as_ref() {
            inner.cache.run_pending_tasks().await;
            inner.client_policies.run_pending_tasks().await;
        }
    }

    /// 当前缓存的应用数（含未知 / 不可用条目）。
    pub fn entry_count(&self) -> u64 {
        self.inner
            .as_ref()
            .map(|inner| inner.cache.entry_count())
            .unwrap_or(0)
    }
}

impl std::fmt::Debug for AppRuntimeCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AppRuntimeCache")
            .field("enabled", &self.is_enabled())
            .field("entries", &self.entry_count())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct MemorySource {
        rows: Mutex<HashMap<String, AppRuntimeSnapshot>>,
        policies: Mutex<HashMap<String, AppClientPolicy>>,
        policy_loads: AtomicUsize,
        loads: AtomicUsize,
        fail: std::sync::atomic::AtomicBool,
    }

    impl MemorySource {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                rows: Mutex::new(HashMap::new()),
                policies: Mutex::new(HashMap::new()),
                policy_loads: AtomicUsize::new(0),
                loads: AtomicUsize::new(0),
                fail: std::sync::atomic::AtomicBool::new(false),
            })
        }

        fn put(&self, snapshot: AppRuntimeSnapshot) {
            self.rows
                .lock()
                .unwrap()
                .insert(snapshot.app_id.clone(), snapshot);
        }

        fn loads(&self) -> usize {
            self.loads.load(Ordering::SeqCst)
        }
    }

    #[async_trait]
    impl AppRuntimeSource for MemorySource {
        async fn load(&self, app_id: &str) -> Result<Option<AppRuntimeSnapshot>, String> {
            self.loads.fetch_add(1, Ordering::SeqCst);
            if self.fail.load(Ordering::SeqCst) {
                return Err("db down".to_string());
            }
            Ok(self.rows.lock().unwrap().get(app_id).cloned())
        }

        async fn load_client_policy(
            &self,
            app_id: &str,
        ) -> Result<Option<AppClientPolicy>, String> {
            self.policy_loads.fetch_add(1, Ordering::SeqCst);
            if self.fail.load(Ordering::SeqCst) {
                return Err("db down".to_string());
            }
            Ok(self.policies.lock().unwrap().get(app_id).cloned())
        }
    }

    fn policy(app_id: &str, access_serial: u64) -> AppClientPolicy {
        AppClientPolicy {
            app_id: app_id.to_string(),
            version: access_serial,
            access_serial,
            ..Default::default()
        }
    }

    fn snapshot(app_id: &str, status: AppStatus, send_qps: u32) -> AppRuntimeSnapshot {
        AppRuntimeSnapshot {
            app_id: app_id.to_string(),
            status,
            quota: AppQuota {
                core: AppCoreQuota {
                    send_qps,
                    ..Default::default()
                },
                ..Default::default()
            },
            version: 1,
        }
    }

    fn cache(source: &Arc<MemorySource>, ttl: Duration, capacity: u64) -> AppRuntimeCache {
        AppRuntimeCache::with_source(
            source.clone(),
            AppRuntimeCacheOptions {
                refresh_interval: ttl,
                capacity,
            },
        )
    }

    #[tokio::test]
    async fn at_most_one_load_per_refresh_interval_per_app() {
        let source = MemorySource::new();
        source.put(snapshot("t1", AppStatus::Active, 7));
        let cache = cache(&source, Duration::from_millis(80), 1024);

        for _ in 0..5 {
            let lookup = cache.lookup("t1").await;
            assert_eq!(lookup.core_quota().send_qps, 7);
        }
        assert_eq!(
            source.loads(),
            1,
            "repeated lookups inside the interval hit memory"
        );

        source.put(snapshot("t1", AppStatus::Suspended, 9));
        assert!(
            cache
                .lookup("t1")
                .await
                .admits_connection(AppAccessPolicy::Strict)
        );
        tokio::time::sleep(Duration::from_millis(120)).await;
        let refreshed = cache.lookup("t1").await;
        assert_eq!(
            source.loads(),
            2,
            "after the interval the row is read again"
        );
        assert!(!refreshed.admits_connection(AppAccessPolicy::Lenient));
        assert_eq!(refreshed.core_quota().send_qps, 9);
    }

    #[tokio::test]
    async fn unknown_app_is_cached_and_short_circuits() {
        let source = MemorySource::new();
        let cache = cache(&source, Duration::from_secs(5), 1024);

        for _ in 0..3 {
            assert!(matches!(cache.lookup("ghost").await, AppLookup::Unknown));
        }
        assert_eq!(source.loads(), 1);
        assert!(
            cache
                .lookup("ghost")
                .await
                .admits_connection(AppAccessPolicy::Lenient)
        );
        assert!(
            !cache
                .lookup("ghost")
                .await
                .admits_connection(AppAccessPolicy::Strict)
        );
        assert_eq!(
            cache.lookup("ghost").await.core_quota(),
            AppCoreQuota::default()
        );
    }

    #[tokio::test]
    async fn source_failure_is_unavailable_and_fails_closed_under_strict() {
        let source = MemorySource::new();
        source.fail.store(true, Ordering::SeqCst);
        let cache = cache(&source, Duration::from_secs(5), 1024);

        let lookup = cache.lookup("t1").await;
        assert!(matches!(lookup, AppLookup::Unavailable));
        assert!(lookup.admits_connection(AppAccessPolicy::Lenient));
        assert!(!lookup.admits_connection(AppAccessPolicy::Strict));
        let _ = cache.lookup("t1").await;
        assert_eq!(
            source.loads(),
            1,
            "failures are cached for the interval too"
        );
    }

    #[tokio::test]
    async fn app_id_is_normalized_before_lookup() {
        let source = MemorySource::new();
        source.put(snapshot("0", AppStatus::Active, 3));
        let cache = cache(&source, Duration::from_secs(5), 1024);

        assert_eq!(cache.lookup("").await.core_quota().send_qps, 3);
        assert_eq!(cache.lookup("default").await.core_quota().send_qps, 3);
        assert_eq!(cache.lookup(" 0 ").await.core_quota().send_qps, 3);
        assert_eq!(source.loads(), 1);
    }

    #[tokio::test]
    async fn capacity_is_bounded() {
        let source = MemorySource::new();
        let cache = cache(&source, Duration::from_secs(60), 64);
        for i in 0..1000 {
            let _ = cache.lookup(&format!("t{i}")).await;
        }
        cache.run_pending_tasks().await;
        assert!(cache.entry_count() <= 64, "entries={}", cache.entry_count());
    }

    #[tokio::test]
    async fn disabled_cache_never_loads() {
        let cache = AppRuntimeCache::disabled();
        assert!(!cache.is_enabled());
        assert!(matches!(cache.lookup("t1").await, AppLookup::Unknown));
        assert_eq!(cache.core_quota("t1").await, AppCoreQuota::default());
        assert!(cache.client_policy("t1").await.is_none());
        assert_eq!(cache.access_serial("t1").await, 0);
    }

    #[tokio::test]
    async fn the_client_policy_is_read_at_most_once_per_interval_without_a_app_row() {
        let source = MemorySource::new();
        source
            .policies
            .lock()
            .unwrap()
            .insert("t1".into(), policy("t1", 7));
        let cache = cache(&source, Duration::from_millis(80), 1024);

        for _ in 0..5 {
            assert_eq!(cache.access_serial("t1").await, 7);
        }
        assert_eq!(source.policy_loads.load(Ordering::SeqCst), 1);
        assert!(matches!(cache.lookup("t1").await, AppLookup::Unknown));

        source
            .policies
            .lock()
            .unwrap()
            .insert("t1".into(), policy("t1", 8));
        assert_eq!(
            cache.access_serial("t1").await,
            7,
            "still inside the interval"
        );
        tokio::time::sleep(Duration::from_millis(120)).await;
        assert_eq!(cache.access_serial("t1").await, 8);
        assert_eq!(source.policy_loads.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn an_invalidated_client_policy_is_read_again_inside_the_interval() {
        let source = MemorySource::new();
        source
            .policies
            .lock()
            .unwrap()
            .insert("t1".into(), policy("t1", 7));
        let cache = cache(&source, Duration::from_secs(60), 1024);
        assert_eq!(cache.access_serial("t1").await, 7);

        source
            .policies
            .lock()
            .unwrap()
            .insert("t1".into(), policy("t1", 8));
        cache.invalidate_client_policy("t1").await;
        assert_eq!(cache.access_serial("t1").await, 8);
        assert_eq!(source.policy_loads.load(Ordering::SeqCst), 2);

        // 另一个应用的条目不受影响；未启用的缓存什么也不做
        cache.invalidate_client_policy("t2").await;
        assert_eq!(cache.access_serial("t1").await, 8);
        assert_eq!(source.policy_loads.load(Ordering::SeqCst), 2);
        AppRuntimeCache::disabled()
            .invalidate_client_policy("t1")
            .await;
    }

    #[tokio::test]
    async fn an_unreadable_client_policy_reads_as_serial_zero_and_is_cached_too() {
        let source = MemorySource::new();
        source.fail.store(true, Ordering::SeqCst);
        let cache = cache(&source, Duration::from_secs(5), 1024);

        assert_eq!(cache.access_serial("t1").await, 0);
        assert_eq!(cache.access_serial("t1").await, 0);
        assert_eq!(source.policy_loads.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn an_absent_client_policy_reads_as_serial_zero() {
        let source = MemorySource::new();
        let cache = cache(&source, Duration::from_secs(5), 1024);
        assert!(cache.client_policy("ghost").await.is_none());
        assert_eq!(cache.access_serial("").await, 0);
    }

    #[test]
    fn policy_parses_case_insensitively() {
        assert_eq!(
            AppAccessPolicy::parse("Strict"),
            Some(AppAccessPolicy::Strict)
        );
        assert_eq!(
            AppAccessPolicy::parse(" lenient "),
            Some(AppAccessPolicy::Lenient)
        );
        assert_eq!(AppAccessPolicy::parse("open"), None);
    }
}
