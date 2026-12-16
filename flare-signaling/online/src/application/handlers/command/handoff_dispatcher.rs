//! 网关失联交接的上报派发。
//!
//! 清扫器每移除一条失联网关上的会话，就把那台设备的交接放进这里的有界队列（[`HandoffQueue`]）；
//! 派发任务（[`HandoffDispatcher`]）从队列取出，经 [`DeviceHandoffReporter`] 送到推送通道。两边
//! 只通过队列相连：推送代理慢或不可达时清扫照常进行，入队不等待，队列满了就丢弃并计数；派发的
//! 在途数量与单次耗时都有上限。暂时性失败按退避重试有限几次（与网关的交接上报相同），被明确
//! 拒绝的不重试；重试用完或被拒绝的交接计数并留日志。

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use futures_util::StreamExt;
use tokio::sync::mpsc;
use tokio::sync::mpsc::error::TrySendError;
use tokio_stream::wrappers::ReceiverStream;
use tracing::{debug, warn};

use crate::domain::ports::device_handoff::{DeviceHandoffReporter, GatewayLostHandoff};

/// 派发的上限。
#[derive(Debug, Clone)]
pub struct HandoffDispatchConfig {
    /// 队列容量。一台网关可能有十万级连接，清扫比上报快时差额先攒在队列里；推送代理长时间不可达
    /// 时队列会满，之后的交接直接丢弃，内存占用不随清扫量增长。
    pub queue_capacity: usize,
    /// 同时在途的上报数。
    pub concurrency: usize,
    /// 单次上报的时限，覆盖解析通道、建连与调用本身。
    pub call_timeout: Duration,
    /// 第一次重试前的等待，之后每次翻倍；每条交接最多尝试 `MAX_ATTEMPTS` 次。等待重试的交接
    /// 占着在途名额，推送代理不可达时队列照样会满、照样丢弃计数，不会无界堆积。
    pub retry_backoff: Duration,
    /// 停机时给已入队交接的宽限，须小于运行时等待任务退出的时间。
    pub shutdown_grace: Duration,
}

impl Default for HandoffDispatchConfig {
    fn default() -> Self {
        Self {
            queue_capacity: 65_536,
            concurrency: 64,
            call_timeout: Duration::from_secs(2),
            retry_backoff: Duration::from_millis(200),
            shutdown_grace: Duration::from_secs(3),
        }
    }
}

/// 每条交接最多尝试的次数（含第一次）。
const MAX_ATTEMPTS: u32 = 3;

/// 交接上报的累计计数（进程内）。
#[derive(Debug, Default)]
pub struct HandoffStats {
    reported: AtomicU64,
    failed: AtomicU64,
    dropped: AtomicU64,
}

impl HandoffStats {
    /// 推送侧已收下的交接数。
    pub fn reported(&self) -> u64 {
        self.reported.load(Ordering::Relaxed)
    }

    /// 没送到推送侧的交接数：暂时性失败（不可达、超时）重试用完，或被明确拒绝。
    pub fn failed(&self) -> u64 {
        self.failed.load(Ordering::Relaxed)
    }

    /// 没能入队（队列已满或派发任务已退出）而丢弃的交接数。
    pub fn dropped(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }
}

/// 队列的写入端，交给清扫器。只有这一份：清扫器退出后队列关闭，派发任务送完剩余的就结束。
pub struct HandoffQueue {
    sender: mpsc::Sender<GatewayLostHandoff>,
    stats: Arc<HandoffStats>,
}

impl HandoffQueue {
    /// 入队一次交接，不等待。队列已满或派发任务已退出时丢弃并计数，返回 `false`。
    pub fn offer(&self, handoff: GatewayLostHandoff) -> bool {
        let (handoff, reason) = match self.sender.try_send(handoff) {
            Ok(()) => return true,
            Err(TrySendError::Full(handoff)) => (handoff, "queue full"),
            Err(TrySendError::Closed(handoff)) => (handoff, "dispatcher stopped"),
        };
        let dropped = self.stats.dropped.fetch_add(1, Ordering::Relaxed) + 1;
        // 队列满时一台网关的清扫会连续丢弃上万次：计数照常累加，日志按 2 的幂次记。
        if dropped.is_power_of_two() {
            warn!(
                app_id = %handoff.app_id,
                gateway_id = %handoff.gateway_id,
                reason,
                dropped_total = dropped,
                "device handoff dropped before reporting"
            );
        }
        false
    }

    pub fn stats(&self) -> &HandoffStats {
        &self.stats
    }
}

/// 队列的读取端：把交接送到推送通道。
pub struct HandoffDispatcher<H: DeviceHandoffReporter> {
    reporter: Arc<H>,
    receiver: mpsc::Receiver<GatewayLostHandoff>,
    stats: Arc<HandoffStats>,
    config: HandoffDispatchConfig,
}

/// 建一对队列与派发器。
pub fn handoff_channel<H: DeviceHandoffReporter>(
    reporter: Arc<H>,
    config: HandoffDispatchConfig,
) -> (HandoffQueue, HandoffDispatcher<H>) {
    let (sender, receiver) = mpsc::channel(config.queue_capacity.max(1));
    let stats = Arc::new(HandoffStats::default());
    (
        HandoffQueue {
            sender,
            stats: stats.clone(),
        },
        HandoffDispatcher {
            reporter,
            receiver,
            stats,
            config,
        },
    )
}

impl<H: DeviceHandoffReporter> HandoffDispatcher<H> {
    pub fn stats(&self) -> Arc<HandoffStats> {
        self.stats.clone()
    }

    /// 派发直到队列关闭（清扫器已退出）。收到 `shutdown` 后不立即停：已入队的交接对应的会话已经
    /// 被移除，不送出去这些设备就收不到补提示，所以再给一个短宽限，到时仍没送完的才放弃。
    pub async fn run(self, shutdown: impl Future<Output = ()>) {
        let Self {
            reporter,
            receiver,
            stats,
            config,
        } = self;
        let reporter: &H = &reporter;
        let stats: &HandoffStats = &stats;
        let config: &HandoffDispatchConfig = &config;
        let deliveries = ReceiverStream::new(receiver).for_each_concurrent(
            config.concurrency.max(1),
            |handoff| async move {
                deliver(reporter, stats, config, handoff).await;
            },
        );
        tokio::pin!(deliveries);
        tokio::pin!(shutdown);
        tokio::select! {
            _ = &mut deliveries => return,
            _ = &mut shutdown => {}
        }
        if tokio::time::timeout(config.shutdown_grace, &mut deliveries)
            .await
            .is_err()
        {
            warn!(
                reported_total = stats.reported(),
                failed_total = stats.failed(),
                dropped_total = stats.dropped(),
                "device handoff reporting stopped with handoffs still queued"
            );
        }
    }
}

/// 上报一次交接：每次尝试限时，暂时性失败（不可达、超时）退避重试，重试共用同一个请求号；
/// 被明确拒绝的不重试。结果只进计数与日志，不向清扫器回传。
async fn deliver<H: DeviceHandoffReporter>(
    reporter: &H,
    stats: &HandoffStats,
    config: &HandoffDispatchConfig,
    handoff: GatewayLostHandoff,
) {
    let call_timeout = config.call_timeout;
    let request_id = uuid::Uuid::new_v4().to_string();
    let mut wait = config.retry_backoff;
    let mut attempt = 1;
    let failure = loop {
        let attempted = reporter.report(&handoff, &request_id);
        let (failure, retryable) = match tokio::time::timeout(call_timeout, attempted).await {
            Ok(Ok(())) => {
                stats.reported.fetch_add(1, Ordering::Relaxed);
                return;
            }
            Ok(Err(error)) => (error.to_string(), error.is_retryable()),
            // 没有应答按暂时性故障处理。
            Err(_) => (
                format!("no answer within {}ms", call_timeout.as_millis()),
                true,
            ),
        };
        if !retryable || attempt >= MAX_ATTEMPTS {
            break failure;
        }
        debug!(
            app_id = %handoff.app_id,
            user_id = %handoff.user_id,
            device_id = %handoff.device_id,
            attempt,
            error = %failure,
            "device handoff report failed, retrying"
        );
        tokio::time::sleep(wait).await;
        wait = wait.saturating_mul(2);
        attempt += 1;
    };
    let failed = stats.failed.fetch_add(1, Ordering::Relaxed) + 1;
    // 推送代理不可用时一台网关的清扫会连续失败上万次：计数照常累加，日志按 2 的幂次记。
    if failed.is_power_of_two() {
        warn!(
            app_id = %handoff.app_id,
            gateway_id = %handoff.gateway_id,
            error = %failure,
            attempt,
            failed_total = failed,
            reported_total = stats.reported(),
            "device handoff report failed"
        );
    } else {
        debug!(
            app_id = %handoff.app_id,
            gateway_id = %handoff.gateway_id,
            user_id = %handoff.user_id,
            device_id = %handoff.device_id,
            error = %failure,
            attempt,
            "device handoff report failed"
        );
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::Mutex;
    use std::sync::atomic::AtomicUsize;

    use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, FlareError, Result};

    use super::*;

    #[derive(Clone, Copy)]
    enum Answer {
        Accept,
        /// 暂时性故障（推送代理不可达）：可重试。
        Unavailable,
        /// 明确拒绝：不可重试。
        Reject,
        Hang,
    }

    /// 推送通道的替身：记下收到的交接、每次尝试的（会话，请求号）与同时在途的峰值。先按脚本
    /// 应答，脚本用完后一律按 `then` 应答。
    struct Recording {
        script: Mutex<VecDeque<Answer>>,
        then: Answer,
        seen: Mutex<Vec<GatewayLostHandoff>>,
        attempts: Mutex<Vec<(String, String)>>,
        in_flight: AtomicUsize,
        peak: AtomicUsize,
    }

    impl Recording {
        fn answering(answer: Answer) -> Arc<Self> {
            Self::scripted([], answer)
        }

        fn scripted(script: impl IntoIterator<Item = Answer>, then: Answer) -> Arc<Self> {
            Arc::new(Self {
                script: Mutex::new(script.into_iter().collect()),
                then,
                seen: Mutex::new(Vec::new()),
                attempts: Mutex::new(Vec::new()),
                in_flight: AtomicUsize::new(0),
                peak: AtomicUsize::new(0),
            })
        }

        fn attempts(&self) -> Vec<(String, String)> {
            self.attempts.lock().unwrap().clone()
        }
    }

    impl DeviceHandoffReporter for Recording {
        async fn report(&self, handoff: &GatewayLostHandoff, request_id: &str) -> Result<()> {
            self.attempts
                .lock()
                .unwrap()
                .push((handoff.session_id.clone(), request_id.to_string()));
            let answer = self.script.lock().unwrap().pop_front().unwrap_or(self.then);
            let in_flight = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            self.peak.fetch_max(in_flight, Ordering::SeqCst);
            let outcome = match answer {
                Answer::Accept => {
                    // 让出执行，别的上报才有机会同时在途。
                    tokio::time::sleep(Duration::from_millis(2)).await;
                    self.seen.lock().unwrap().push(handoff.clone());
                    Ok(())
                }
                Answer::Unavailable => Err(ErrorBuilder::new(
                    ErrorCode::ServiceUnavailable,
                    "push proxy unreachable",
                )
                .build_error()),
                Answer::Reject => Err(FlareError::system("push proxy rejected the handoff")),
                Answer::Hang => std::future::pending().await,
            };
            self.in_flight.fetch_sub(1, Ordering::SeqCst);
            outcome
        }
    }

    fn handoff(session: usize) -> GatewayLostHandoff {
        GatewayLostHandoff {
            app_id: "app-a".to_string(),
            user_id: format!("user-{session}"),
            device_id: "phone".to_string(),
            session_id: format!("session-{session}"),
            gateway_id: "gw-dead".to_string(),
            since_ms: 1_000,
            occurred_at_ms: 2_000,
        }
    }

    fn config(concurrency: usize, call_timeout: Duration) -> HandoffDispatchConfig {
        HandoffDispatchConfig {
            queue_capacity: 1_024,
            concurrency,
            call_timeout,
            retry_backoff: Duration::from_millis(1),
            shutdown_grace: Duration::from_millis(200),
        }
    }

    /// 入队的交接全部送到推送通道，同时在途的不超过并发上限；队列关闭后派发结束。
    #[tokio::test]
    async fn queued_handoffs_are_reported_within_the_concurrency_limit() {
        let reporter = Recording::answering(Answer::Accept);
        let (queue, dispatcher) =
            handoff_channel(reporter.clone(), config(4, Duration::from_secs(5)));
        let stats = dispatcher.stats();
        for session in 0..40 {
            assert!(queue.offer(handoff(session)));
        }
        drop(queue);

        dispatcher.run(std::future::pending()).await;

        assert_eq!(stats.reported(), 40);
        assert_eq!((stats.failed(), stats.dropped()), (0, 0));
        let mut sessions: Vec<String> = reporter
            .seen
            .lock()
            .unwrap()
            .iter()
            .map(|handoff| handoff.session_id.clone())
            .collect();
        sessions.sort();
        sessions.dedup();
        assert_eq!(sessions.len(), 40);
        let peak = reporter.peak.load(Ordering::SeqCst);
        assert!((2..=4).contains(&peak), "peak in flight was {peak}");
    }

    /// 被明确拒绝的上报不重试；没有应答的按暂时性故障重试到上限。两者最后都只计数，不卡住后面的
    /// 交接。
    #[tokio::test]
    async fn rejected_and_unanswered_reports_are_counted_as_failed() {
        for (answer, attempts_each) in [(Answer::Reject, 1), (Answer::Hang, MAX_ATTEMPTS)] {
            let reporter = Recording::answering(answer);
            let (queue, dispatcher) =
                handoff_channel(reporter.clone(), config(8, Duration::from_millis(20)));
            let stats = dispatcher.stats();
            for session in 0..5 {
                assert!(queue.offer(handoff(session)));
            }
            drop(queue);

            tokio::time::timeout(
                Duration::from_secs(5),
                dispatcher.run(std::future::pending()),
            )
            .await
            .expect("unanswered reports must not hold the dispatcher");

            assert_eq!(stats.failed(), 5);
            assert_eq!(stats.reported(), 0);
            assert_eq!(reporter.attempts().len(), 5 * attempts_each as usize);
        }
    }

    /// 暂时性失败退避重试，重试带同一个请求号，送到后算成功、不算失败。
    #[tokio::test]
    async fn a_transient_failure_is_retried_under_the_same_request_id() {
        let reporter =
            Recording::scripted([Answer::Unavailable, Answer::Unavailable], Answer::Accept);
        let (queue, dispatcher) =
            handoff_channel(reporter.clone(), config(4, Duration::from_secs(5)));
        let stats = dispatcher.stats();
        assert!(queue.offer(handoff(1)));
        drop(queue);

        dispatcher.run(std::future::pending()).await;

        // 两次暂时性失败、第三次收下。
        let attempts = reporter.attempts();
        assert_eq!(attempts.len(), 3);
        assert!(
            attempts
                .iter()
                .all(|attempt| *attempt == ("session-1".to_string(), attempts[0].1.clone())),
            "retries of one handoff share a request id: {attempts:?}"
        );
        assert_eq!(reporter.seen.lock().unwrap().len(), 1);
        assert_eq!((stats.reported(), stats.failed()), (1, 0));
    }

    /// 一直失败的交接尝试到上限就放弃并计数，不无限重试；不同交接的请求号各不相同。
    #[tokio::test]
    async fn a_handoff_that_keeps_failing_is_given_up_after_the_attempt_limit() {
        let reporter = Recording::answering(Answer::Unavailable);
        let (queue, dispatcher) =
            handoff_channel(reporter.clone(), config(4, Duration::from_secs(5)));
        let stats = dispatcher.stats();
        assert!(queue.offer(handoff(1)));
        assert!(queue.offer(handoff(2)));
        drop(queue);

        tokio::time::timeout(
            Duration::from_secs(5),
            dispatcher.run(std::future::pending()),
        )
        .await
        .expect("retries are bounded");

        let attempts = reporter.attempts();
        assert_eq!(attempts.len(), 2 * MAX_ATTEMPTS as usize);
        let mut request_ids: Vec<&str> = attempts.iter().map(|(_, id)| id.as_str()).collect();
        request_ids.sort_unstable();
        request_ids.dedup();
        assert_eq!(
            request_ids.len(),
            2,
            "one request id per handoff: {attempts:?}"
        );
        assert_eq!(
            (stats.reported(), stats.failed(), stats.dropped()),
            (0, 2, 0)
        );
    }

    /// 入队不等待：队列满了或派发任务已退出，交接被丢弃并计数。
    #[tokio::test]
    async fn a_full_or_closed_queue_drops_instead_of_waiting() {
        let (queue, dispatcher) = handoff_channel(
            Recording::answering(Answer::Accept),
            HandoffDispatchConfig {
                queue_capacity: 2,
                ..config(1, Duration::from_secs(5))
            },
        );
        assert!(queue.offer(handoff(1)));
        assert!(queue.offer(handoff(2)));
        assert!(!queue.offer(handoff(3)));
        assert_eq!(queue.stats().dropped(), 1);

        drop(dispatcher);
        assert!(!queue.offer(handoff(4)));
        assert_eq!(queue.stats().dropped(), 2);
        assert_eq!(queue.stats().reported(), 0);
    }

    /// 停机后已入队的交接仍在宽限内送出；清扫器还没退出（队列没关）也不会一直等下去。
    #[tokio::test]
    async fn shutdown_drains_what_is_already_queued() {
        let reporter = Recording::answering(Answer::Accept);
        let (queue, dispatcher) =
            handoff_channel(reporter.clone(), config(4, Duration::from_secs(5)));
        let stats = dispatcher.stats();
        for session in 0..8 {
            assert!(queue.offer(handoff(session)));
        }

        tokio::time::timeout(Duration::from_secs(5), dispatcher.run(async {}))
            .await
            .expect("the dispatcher stops once the grace is over");

        assert_eq!(stats.reported(), 8);
        drop(queue);
    }
}
