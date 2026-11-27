//! 流控器值对象
//!
//! 负责会话QPS、群聊fanout、系统反压检查

use flare_im_server_runtime::error::{FlareError, Result};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use crate::domain::ports::SessionQpsCounterPort;
use crate::domain::service::RouteContext;

/// 监控客户端trait，用于查询系统反压信号
pub trait MonitoringClient: Send + Sync {
    /// 获取JetStream Lag值
    async fn get_jetstream_lag(&self) -> flare_im_server_runtime::error::Result<u64>;

    /// 获取Storage写入延迟（P99）
    async fn get_storage_latency(&self) -> flare_im_server_runtime::error::Result<f64>;
}

/// Noop 监控客户端实现（用于不需要监控的场景）
pub struct NoopMonitoringClient;

impl MonitoringClient for NoopMonitoringClient {
    async fn get_jetstream_lag(&self) -> flare_im_server_runtime::error::Result<u64> {
        Ok(0)
    }

    async fn get_storage_latency(&self) -> flare_im_server_runtime::error::Result<f64> {
        Ok(0.0)
    }
}

/// 默认的流控器类型（使用 NoopMonitoringClient）
pub type DefaultFlowController = FlowController<NoopMonitoringClient>;

/// 计数不可用时 WARN 的最小间隔，期间的失败次数在下一条里补记。
const COUNTER_FAILURE_LOG_INTERVAL: Duration = Duration::from_secs(60);

/// 计数失败的日志节流：每个间隔只放行一条，带上被压下的次数。
#[derive(Default)]
struct FailureLog {
    last: Option<Instant>,
    suppressed: u64,
}

impl FailureLog {
    /// 这次失败该记日志时返回此前被压下的次数。
    fn admit(&mut self, now: Instant) -> Option<u64> {
        if self
            .last
            .is_some_and(|last| now.duration_since(last) < COUNTER_FAILURE_LOG_INTERVAL)
        {
            self.suppressed += 1;
            return None;
        }
        self.last = Some(now);
        Some(std::mem::take(&mut self.suppressed))
    }
}

/// 热点会话信息
#[derive(Debug, Clone)]
#[allow(dead_code)]
struct HotSessionInfo {
    last_detected: std::time::SystemTime,
    current_qps: u32,
    degraded: bool,
}

/// 流控器
///
/// 职责：
/// - 会话级QPS限制（滑动窗口）
/// - 群聊fanout限制
/// - 系统反压检测（JetStream Lag、Storage延迟）
/// - 热点会话降级
///
/// 使用泛型参数以支持 Rust 2024 原生 async fn in traits
pub struct FlowController<MC> {
    /// 会话级QPS限制（默认50 QPS）
    session_qps_limit: u32,
    /// 热点会话阈值（超过此值触发降级）
    hot_session_threshold: u32,
    /// 是否启用反压检测
    backpressure_enabled: bool,
    /// 会话 QPS 计数（未配置时 QPS 视为 0）
    session_qps_counter: Option<Arc<dyn SessionQpsCounterPort>>,
    /// 监控客户端（用于反压信号）
    monitoring_client: Option<Arc<MC>>,
    /// 热点会话缓存
    hot_sessions: Arc<RwLock<HashMap<String, HotSessionInfo>>>,
    /// 计数失败的日志节流
    counter_failures: Mutex<FailureLog>,
}

impl<MC: MonitoringClient> Default for FlowController<MC> {
    fn default() -> Self {
        Self::new()
    }
}

impl<MC: MonitoringClient> FlowController<MC> {
    pub fn new() -> Self {
        Self {
            session_qps_limit: 50,
            hot_session_threshold: 100,
            backpressure_enabled: false,
            session_qps_counter: None,
            monitoring_client: None,
            hot_sessions: Arc::new(RwLock::new(HashMap::new())),
            counter_failures: Mutex::default(),
        }
    }

    pub fn with_session_qps_counter(mut self, counter: Arc<dyn SessionQpsCounterPort>) -> Self {
        self.session_qps_counter = Some(counter);
        self
    }

    pub fn with_session_qps_limit(mut self, limit: u32) -> Self {
        self.session_qps_limit = limit;
        self
    }

    /// 是否对会话 QPS 计数（流控开关打开时由装配接上计数端口）。
    pub fn counts_session_qps(&self) -> bool {
        self.session_qps_counter.is_some()
    }

    pub fn with_monitoring_client(mut self, monitoring_client: Arc<MC>) -> Self {
        self.monitoring_client = Some(monitoring_client);
        self.backpressure_enabled = true;
        self
    }

    /// 查询会话QPS（经计数端口；未配置时为 0）。计数不可用时放行并告警：计数存储故障不能变成
    /// 拒绝全部消息；告警按 [`COUNTER_FAILURE_LOG_INTERVAL`] 节流，不按消息刷屏。
    async fn get_session_qps(&self, conversation_id: &str) -> u32 {
        let Some(counter) = &self.session_qps_counter else {
            return 0;
        };
        match counter.increment(conversation_id).await {
            Ok(qps) => qps,
            Err(error) => {
                let admitted = self
                    .counter_failures
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .admit(Instant::now());
                if let Some(suppressed_failures) = admitted {
                    tracing::warn!(%error, conversation_id, suppressed_failures, "session QPS counter unavailable; message not rate limited");
                }
                0
            }
        }
    }

    /// 查询JetStream Lag（反压信号之一）
    async fn get_jetstream_lag(&self) -> Result<u64> {
        if let Some(client) = &self.monitoring_client {
            client.get_jetstream_lag().await
        } else {
            Ok(0)
        }
    }

    /// 查询Storage写入延迟（反压信号之一）
    async fn get_storage_latency(&self) -> Result<f64> {
        if let Some(client) = &self.monitoring_client {
            client.get_storage_latency().await
        } else {
            Ok(0.0)
        }
    }

    /// 检查是否为热点会话
    fn is_hot_session(&self, _conversation_id: &str, current_qps: u32) -> bool {
        current_qps > self.hot_session_threshold
    }

    /// 更新热点会话信息
    fn update_hot_session(&self, conversation_id: &str, current_qps: u32) {
        // 热点会话缓存只是统计快照，不是完整性敏感数据。
        // 用 unwrap 会让「某处 panic 毒化了锁」升级成「此后每次路由都 panic」，
        // 故障从一次异常放大成持续不可用——中毒后取回内层数据继续用。
        let mut hot_sessions = self
            .hot_sessions
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let info = HotSessionInfo {
            last_detected: std::time::SystemTime::now(),
            current_qps,
            degraded: current_qps > self.hot_session_threshold,
        };
        hot_sessions.insert(conversation_id.to_string(), info);
    }

    /// 检查会话是否已被降级
    fn is_session_degraded(&self, conversation_id: &str) -> bool {
        let hot_sessions = self
            .hot_sessions
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(info) = hot_sessions.get(conversation_id) {
            info.degraded
        } else {
            false
        }
    }

    /// 流控检查
    ///
    /// # 检查项
    /// 1. 会话级QPS限制（Redis滑动窗口）
    /// 2. 群聊fanout限制（大群消息批次限制）
    /// 3. 系统反压信号（JetStream Lag、Storage延迟）
    /// 4. 热点会话降级
    pub async fn check(&self, ctx: &RouteContext) -> Result<()> {
        // 1. 检查会话QPS（Redis INCR + EXPIRE）
        let conversation_id_str = ctx.conversation_id.as_deref();
        let session_qps = if let Some(conversation_id) = conversation_id_str {
            let qps = self.get_session_qps(conversation_id).await;
            // 检查是否为热点会话
            if self.is_hot_session(conversation_id, qps) {
                self.update_hot_session(conversation_id, qps);
                // 如果会话已被降级，则延迟推送
                if self.is_session_degraded(conversation_id) {
                    // 延迟推送逻辑（可以根据需要调整延迟时间）
                    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                }
            }
            qps
        } else {
            0
        };

        if ctx.conversation_id.is_some() && session_qps > self.session_qps_limit {
            return Err(FlareError::system(format!(
                "Session QPS limit exceeded: {} > {}",
                session_qps, self.session_qps_limit
            )));
        }

        // 2. 检查群聊fanout（大群消息批次限制）
        // 对于群聊消息，检查接收者数量是否超过限制
        // 注意：这里的实现需要从ctx中获取消息类型和接收者信息

        // 3. 检查系统反压信号（JetStream Lag > 10000 或 Storage P99 > 500ms）
        if self.backpressure_enabled {
            // 检查JetStream Lag
            let jetstream_lag = self.get_jetstream_lag().await?;
            if jetstream_lag > 10000 {
                return Err(FlareError::system(format!(
                    "JetStream lag too high: {}",
                    jetstream_lag
                )));
            }

            // 检查Storage写入延迟
            let storage_latency = self.get_storage_latency().await?;
            if storage_latency > 500.0 {
                return Err(FlareError::system(format!(
                    "Storage latency too high: {}ms",
                    storage_latency
                )));
            }
        }

        tracing::trace!(
            conversation_id = ?ctx.conversation_id,
            svid = %ctx.svid,
            session_qps,
            "Flow control check passed"
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU32, Ordering};

    /// Counts every call in one window, or fails like an unreachable Redis.
    struct Counter {
        calls: AtomicU32,
        fail: bool,
    }
    #[async_trait::async_trait]
    impl SessionQpsCounterPort for Counter {
        async fn increment(&self, _: &str) -> Result<u32> {
            if self.fail {
                return Err(FlareError::system("redis down"));
            }
            Ok(self.calls.fetch_add(1, Ordering::SeqCst) + 1)
        }
    }

    fn counter(fail: bool) -> Arc<Counter> {
        Arc::new(Counter {
            calls: AtomicU32::new(0),
            fail,
        })
    }

    fn ctx() -> RouteContext {
        RouteContext {
            svid: "svid.im".into(),
            conversation_id: Some("c1".into()),
            user_id: None,
            tenant_id: None,
            client_geo: None,
            login_gateway: None,
        }
    }

    #[tokio::test]
    async fn without_a_counter_every_message_passes() {
        let fc = DefaultFlowController::new().with_session_qps_limit(1);
        for _ in 0..10 {
            fc.check(&ctx()).await.unwrap();
        }
    }

    #[tokio::test]
    async fn a_session_over_the_limit_is_refused_within_the_window() {
        let fc = DefaultFlowController::new()
            .with_session_qps_limit(2)
            .with_session_qps_counter(counter(false));
        fc.check(&ctx()).await.unwrap();
        fc.check(&ctx()).await.unwrap();
        let error = fc.check(&ctx()).await.unwrap_err();
        assert!(error.to_string().contains("Session QPS limit exceeded"));
    }

    #[tokio::test]
    async fn an_unavailable_counter_lets_messages_through() {
        let fc = DefaultFlowController::new()
            .with_session_qps_limit(1)
            .with_session_qps_counter(counter(true));
        for _ in 0..5 {
            fc.check(&ctx()).await.unwrap();
        }
    }

    #[test]
    fn counter_failures_are_logged_once_per_interval_with_the_suppressed_count() {
        let mut log = FailureLog::default();
        let start = Instant::now();
        assert_eq!(log.admit(start), Some(0));
        for second in 1..=59 {
            assert_eq!(log.admit(start + Duration::from_secs(second)), None);
        }
        assert_eq!(log.admit(start + COUNTER_FAILURE_LOG_INTERVAL), Some(59));
        assert_eq!(log.admit(start + COUNTER_FAILURE_LOG_INTERVAL), None);
        assert_eq!(log.admit(start + COUNTER_FAILURE_LOG_INTERVAL * 3), Some(1));
    }

    #[tokio::test]
    async fn an_unavailable_counter_logs_one_warning_for_a_burst_of_messages() {
        let fc = DefaultFlowController::new()
            .with_session_qps_limit(1)
            .with_session_qps_counter(counter(true));
        for _ in 0..100 {
            fc.check(&ctx()).await.unwrap();
        }
        let log = fc.counter_failures.lock().unwrap();
        assert!(log.last.is_some());
        assert_eq!(log.suppressed, 99);
    }

    #[tokio::test]
    async fn messages_without_a_conversation_are_not_counted() {
        let count = counter(false);
        let fc = DefaultFlowController::new()
            .with_session_qps_limit(1)
            .with_session_qps_counter(count.clone());
        let mut no_conversation = ctx();
        no_conversation.conversation_id = None;
        for _ in 0..3 {
            fc.check(&no_conversation).await.unwrap();
        }
        assert_eq!(count.calls.load(Ordering::SeqCst), 0);
    }
}
