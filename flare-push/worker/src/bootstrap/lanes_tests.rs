//! 消费者通道配置的测试。

mod retry_policy_tests {
    use super::super::*;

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

mod tests {
    use super::super::*;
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
