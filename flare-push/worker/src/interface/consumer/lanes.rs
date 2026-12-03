//! 推送任务的四个消费者：在线投递，与离线任务的三条优先级通道（单聊、群、批量）。
//!
//! 一个主题一个消费者，各有自己的消费组与并发：批量通道（大群波次、@所有人、摘要、补提示）
//! 积压时，单聊通道与在线投递照常推进。消费组不同，在 JetStream 上就是不同的 durable；启动时
//! 清理陈旧 durable 只清同一个消费组的，四个消费者互不误删。

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use flare_im_server_runtime::mq::consumer::{ConsumerConfig, RetryBackoff};
use flare_im_server_runtime::mq::kafka::{KafkaConsumerConfig, KafkaProducerConfig};
use flare_im_server_runtime::mq::nats::{NatsConsumerConfig, NatsProducerConfig, NatsStreamSpec};

/// 每个消费者同时处理多少条。四个主题各一个消费者：批量通道积压时，单聊与在线投递照常。
/// 配置在 `[services.push_worker.concurrency]`，没写的字段用缺省值。
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ConsumerConcurrency {
    pub online: usize,
    /// 单聊、紧急、点名与修正。
    pub offline: usize,
    /// 群里的普通提示与尾部刷新。
    pub offline_group: usize,
    /// 大群波次、@所有人 波次、摘要与补提示。
    pub offline_bulk: usize,
}

impl Default for ConsumerConcurrency {
    /// 单聊通道拿得最多：批量通道再忙，也只占它自己那一份。
    fn default() -> Self {
        Self {
            online: 128,
            offline: 64,
            offline_group: 32,
            offline_bulk: 16,
        }
    }
}

/// 四个消费者各自的主题。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LaneTopics {
    pub online: String,
    pub offline: String,
    pub offline_group: String,
    pub offline_bulk: String,
}

/// 消费的是在线任务还是离线任务。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LaneKind {
    Online,
    Offline,
}

/// 一个消费者的形状。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LaneSpec {
    /// 任务名前缀，也用在日志里。
    pub name: &'static str,
    pub kind: LaneKind,
    pub topic: String,
    pub group: String,
    pub concurrency: usize,
    /// 新建的 durable 从此刻之后开始投递，不重放流里的历史。
    pub deliver_from_new: bool,
}

/// 四个消费者。在线投递沿用配置的消费组；离线三条通道在它后面加后缀。
///
/// 在线投递只管此刻：它的订阅从「在线加离线」收窄成只有在线之后，durable 是新建的，从此刻开始
/// 投递，不把流里已经过时的在线任务再推一遍（客户端连上后自己同步）。离线通道的新 durable 从头
/// 投递：没送到的提示要送，已经送过的有回执去重，过期的直接确认。
pub fn lane_specs(
    consumer_group: &str,
    topics: &LaneTopics,
    concurrency: ConsumerConcurrency,
) -> Vec<LaneSpec> {
    let base = consumer_group.trim();
    vec![
        LaneSpec {
            name: "push-online",
            kind: LaneKind::Online,
            topic: topics.online.clone(),
            group: base.to_string(),
            concurrency: concurrency.online,
            deliver_from_new: true,
        },
        LaneSpec {
            name: "push-offline",
            kind: LaneKind::Offline,
            topic: topics.offline.clone(),
            group: format!("{base}-offline"),
            concurrency: concurrency.offline,
            deliver_from_new: false,
        },
        LaneSpec {
            name: "push-offline-group",
            kind: LaneKind::Offline,
            topic: topics.offline_group.clone(),
            group: format!("{base}-offline-group"),
            concurrency: concurrency.offline_group,
            deliver_from_new: false,
        },
        LaneSpec {
            name: "push-offline-bulk",
            kind: LaneKind::Offline,
            topic: topics.offline_bulk.clone(),
            group: format!("{base}-offline-bulk"),
            concurrency: concurrency.offline_bulk,
            deliver_from_new: false,
        },
    ]
}

/// 一个消费者的 broker 设置：服务配置原样带过来，只换消费组与新建 durable 的起点。
pub struct LaneBrokerSettings<C> {
    inner: Arc<C>,
    group: String,
    deliver_from_new: bool,
}

impl<C> LaneBrokerSettings<C> {
    pub fn new(inner: Arc<C>, spec: &LaneSpec) -> Self {
        Self {
            inner,
            group: spec.group.clone(),
            deliver_from_new: spec.deliver_from_new,
        }
    }
}

impl<C: NatsConsumerConfig> NatsConsumerConfig for LaneBrokerSettings<C> {
    fn nats_url(&self) -> &str {
        NatsConsumerConfig::nats_url(self.inner.as_ref())
    }
    fn consumer_group(&self) -> &str {
        &self.group
    }
    fn enable_manual_ack(&self) -> bool {
        self.inner.enable_manual_ack()
    }
    fn batch_size(&self) -> usize {
        self.inner.batch_size()
    }
    fn batch_timeout_ms(&self) -> u64 {
        self.inner.batch_timeout_ms()
    }
    fn ack_wait_secs(&self) -> u64 {
        self.inner.ack_wait_secs()
    }
    fn max_deliver(&self) -> i64 {
        self.inner.max_deliver()
    }
    fn max_ack_pending(&self) -> i64 {
        self.inner.max_ack_pending()
    }
    fn enable_durable(&self) -> bool {
        self.inner.enable_durable()
    }
    fn deliver_from_new(&self) -> bool {
        self.deliver_from_new
    }
    fn stream_specs(&self) -> Vec<NatsStreamSpec> {
        NatsConsumerConfig::stream_specs(self.inner.as_ref())
    }
}

impl<C: NatsProducerConfig> NatsProducerConfig for LaneBrokerSettings<C> {
    fn nats_url(&self) -> &str {
        NatsProducerConfig::nats_url(self.inner.as_ref())
    }
    fn timeout_ms(&self) -> u64 {
        self.inner.timeout_ms()
    }
    fn retries(&self) -> u32 {
        self.inner.retries()
    }
    fn retry_backoff_ms(&self) -> u64 {
        self.inner.retry_backoff_ms()
    }
    fn stream_specs(&self) -> Vec<NatsStreamSpec> {
        NatsProducerConfig::stream_specs(self.inner.as_ref())
    }
}

impl<C: KafkaProducerConfig> KafkaProducerConfig for LaneBrokerSettings<C> {
    fn kafka_brokers(&self) -> Vec<String> {
        self.inner.kafka_brokers()
    }
    fn kafka_client_id(&self) -> &str {
        self.inner.kafka_client_id()
    }
    fn kafka_acks(&self) -> &str {
        self.inner.kafka_acks()
    }
    fn kafka_compression(&self) -> &str {
        self.inner.kafka_compression()
    }
    fn kafka_linger_ms(&self) -> u64 {
        self.inner.kafka_linger_ms()
    }
    fn kafka_batch_size_bytes(&self) -> usize {
        self.inner.kafka_batch_size_bytes()
    }
    fn kafka_message_timeout_ms(&self) -> u64 {
        self.inner.kafka_message_timeout_ms()
    }
    fn kafka_request_timeout_ms(&self) -> u64 {
        self.inner.kafka_request_timeout_ms()
    }
    fn kafka_enable_idempotence(&self) -> bool {
        self.inner.kafka_enable_idempotence()
    }
    fn kafka_max_in_flight_requests_per_connection(&self) -> u32 {
        self.inner.kafka_max_in_flight_requests_per_connection()
    }
    fn kafka_options(&self) -> HashMap<String, String> {
        self.inner.kafka_options()
    }
}

impl<C: KafkaConsumerConfig> KafkaConsumerConfig for LaneBrokerSettings<C> {
    fn kafka_consumer_group(&self) -> &str {
        &self.group
    }
    fn kafka_enable_auto_commit(&self) -> bool {
        self.inner.kafka_enable_auto_commit()
    }
    fn kafka_auto_offset_reset(&self) -> &str {
        self.inner.kafka_auto_offset_reset()
    }
}

/// 推送消费者的重试次数上限（四个消费者共用，各自只改并发）。
///
/// handler 遇到暂时性失败（Access Gateway 停机或重启、网关过载、离线推送后端暂时不可用）
/// 返回 Nack，交给 JetStream 按 [`push_delivery_retry_backoff`] 延迟重投：12 次重试的等待合计
/// 135 s，之后仍失败才进 `flare.im.dlq.push-delivery`。不设退避时 NAK 立即重投，连接被拒在
/// 毫秒内返回，默认的 3 次重试会在同一瞬间用完，停机或重启窗口里的推送照样进 DLQ（W6-S2 F4）。
///
/// 首投加全部重试不得超过 JetStream 的最大投递次数，否则 broker 先停止投递，消息既不送达
/// 也不进 DLQ；见 `retry_policy_tests` 的门禁。
pub const PUSH_DELIVERY_MAX_RETRIES: u32 = 12;

/// 推送重投的退避：1 s 起翻倍，封顶 15 s。网关恢复后，处于退避中的推送最迟 15 s 内重投。
pub fn push_delivery_retry_backoff() -> RetryBackoff {
    RetryBackoff::new(Duration::from_secs(1), Duration::from_secs(15))
}

/// 推送消费者的共同配置；每个消费者再按自己的并发设置覆盖 `concurrency`。
pub fn push_consumer_config(batch_size: usize, batch_timeout_ms: u64) -> ConsumerConfig {
    ConsumerConfig::default()
        .with_concurrency(128)
        .with_batch_size(batch_size)
        .with_batch_timeout_ms(batch_timeout_ms)
        .with_ordered(true)
        .with_max_retries(PUSH_DELIVERY_MAX_RETRIES)
        .with_retry_backoff(push_delivery_retry_backoff())
}

#[cfg(test)]
mod retry_policy_tests {
    use super::*;

    /// 只实现必需项的消费者配置：`build_nats_consumer_tasks_*` 按流解析时只保留这几项，
    /// `max_deliver` 等一律取 trait 默认值，所以这里读到的就是 JetStream 消费者实际的
    /// 最大投递次数。
    struct EffectiveNatsConsumer;

    impl NatsConsumerConfig for EffectiveNatsConsumer {
        fn nats_url(&self) -> &str {
            "nats://127.0.0.1:1"
        }
        fn consumer_group(&self) -> &str {
            "push-worker"
        }
        fn enable_manual_ack(&self) -> bool {
            true
        }
        fn batch_size(&self) -> usize {
            64
        }
        fn batch_timeout_ms(&self) -> u64 {
            50
        }
        fn enable_durable(&self) -> bool {
            true
        }
    }

    /// 门禁：推送的重试预算覆盖停机与重启窗口，且首投加全部重试落在 JetStream 的
    /// `max_deliver` 之内（否则 broker 先停投，消息既不送达也不进 DLQ）。
    #[test]
    fn push_retry_budget_spans_a_restart_window_inside_max_deliver() {
        let consumer = push_consumer_config(64, 50);
        let backoff = consumer
            .retry_backoff
            .expect("push consumer retries with backoff");
        let max_deliver = EffectiveNatsConsumer.max_deliver();
        println!(
            "push retries {} over {:?}, max_deliver {max_deliver}",
            consumer.max_retries,
            backoff.total_for(consumer.max_retries)
        );
        assert_eq!(consumer.max_retries, PUSH_DELIVERY_MAX_RETRIES);
        // 首投 + max_retries 次重投 ≤ max_deliver。
        assert!(i64::from(consumer.max_retries) < max_deliver);
        // W6-S2：core 从 stop 到重新 healthy 约 16 s（停机 5.3 s、间隔 5 s、启动 11 s）；
        // 重试窗口至少留出它的数倍。
        assert!(backoff.total_for(consumer.max_retries) >= Duration::from_secs(120));
        assert!(backoff.delay_for(0) > Duration::ZERO);
        assert!(backoff.delay_for(u32::MAX) <= Duration::from_secs(15));
        assert!(consumer.ordered);
        assert!(consumer.enable_dlq);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flare_im_core_contracts::constants::topics::{
        TOPIC_PUSH_OFFLINE, TOPIC_PUSH_OFFLINE_BULK, TOPIC_PUSH_OFFLINE_GROUP, TOPIC_PUSH_ONLINE,
    };

    /// 与 JetStream 清理陈旧 durable 的前缀同样的写法：`consumer_{组}_{流}_`，非字母数字换成 `-`。
    fn durable_prefix(group: &str, stream: &str) -> String {
        let sanitize = |value: &str| {
            value
                .chars()
                .map(|ch| {
                    if ch.is_ascii_alphanumeric() {
                        ch.to_ascii_lowercase()
                    } else {
                        '-'
                    }
                })
                .collect::<String>()
        };
        format!("consumer_{}_{}_", sanitize(group), sanitize(stream))
    }

    fn specs(group: &str) -> Vec<LaneSpec> {
        let topics = LaneTopics {
            online: TOPIC_PUSH_ONLINE.to_string(),
            offline: TOPIC_PUSH_OFFLINE.to_string(),
            offline_group: TOPIC_PUSH_OFFLINE_GROUP.to_string(),
            offline_bulk: TOPIC_PUSH_OFFLINE_BULK.to_string(),
        };
        lane_specs(group, &topics, ConsumerConcurrency::default())
    }

    /// 一个主题一个消费者；任何一个消费组的清理前缀都不会碰到别的消费组的 durable。
    #[test]
    fn every_subject_has_its_own_group_and_no_group_prunes_another() {
        let lanes = specs("push-worker");
        let topics: Vec<&str> = lanes.iter().map(|lane| lane.topic.as_str()).collect();
        assert_eq!(
            topics,
            vec![
                TOPIC_PUSH_ONLINE,
                TOPIC_PUSH_OFFLINE,
                TOPIC_PUSH_OFFLINE_GROUP,
                TOPIC_PUSH_OFFLINE_BULK
            ]
        );
        for lane in &lanes {
            for other in &lanes {
                if lane.group == other.group {
                    continue;
                }
                let durable = format!(
                    "{}0123456789abcdef",
                    durable_prefix(&other.group, "FLARE_PUSH")
                );
                assert!(
                    !durable.starts_with(&durable_prefix(&lane.group, "FLARE_PUSH")),
                    "{} would prune {}",
                    lane.group,
                    other.group
                );
            }
        }
        assert_eq!(lanes[0].group, "push-worker", "在线投递沿用原来的消费组");
        assert!(lanes[0].deliver_from_new, "在线投递不重放过时的在线任务");
        assert!(lanes[1..].iter().all(|lane| !lane.deliver_from_new));
        assert!(lanes[1..].iter().all(|lane| lane.kind == LaneKind::Offline));
    }

    /// 缺省并发让单聊通道拿得最多：批量通道积压时它照常推进。
    #[test]
    fn the_direct_lane_is_never_the_smallest() {
        let concurrency = ConsumerConcurrency::default();
        assert!(concurrency.offline >= concurrency.offline_group);
        assert!(concurrency.offline_group >= concurrency.offline_bulk);
        assert!(concurrency.offline_bulk > 0);
    }
}
