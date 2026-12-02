//! 接口层：推送消费者与定时驱动的入口
//!
//! ## 消费者列表
//! - `PushEventHandler`: 处理 TOPIC_PUSH_EVENTS（事件推送）
//! - `PushMessageHandler`: 处理 TOPIC_PUSH_MESSAGES（消息推送）
//! - `PushHandler`: 处理 TOPIC_PUSH_ENVELOPE（统一推送信封：ACK、通知、CustomData、系统消息）
//! - `PushHandoffHandler`: 处理 TOPIC_PUSH_HANDOFF（设备交接：对转入推送通道的设备补提示）
//! - `NotifyDueLoop`：领取防打扰闸门到期队列里的条目（尾部刷新、推迟的提示、群会话的波次），交给路由处理

pub mod event_consumer;
pub mod handoff_consumer;
pub mod message_consumer;
pub mod notify_due;
pub mod push_consumer;

use flare_im_server_runtime::mq::consumer::{ConsumerError, MessageResult};

/// A source message may be acknowledged only after its dead-letter copy is
/// durably accepted. Propagate publish failure to the consumer runtime, which
/// retains/nacks the source (or applies its own configured failure policy).
fn acknowledge_after_dlq<E: std::fmt::Display>(
    publish: Result<(), E>,
) -> Result<MessageResult, ConsumerError> {
    publish
        .map(|()| MessageResult::Ack)
        .map_err(|error| ConsumerError::DeadLetter(error.to_string()))
}

// 导出 Handler
pub use event_consumer::PushEventHandler;
pub use handoff_consumer::PushHandoffHandler;
pub use message_consumer::PushMessageHandler;
pub use notify_due::{DueContextFactory, NotifyDueLoop};
pub use push_consumer::PushHandler;

#[cfg(test)]
mod dlq_tests {
    use super::*;

    #[test]
    fn source_is_acknowledged_only_after_dlq_publish_succeeds() {
        assert!(matches!(
            acknowledge_after_dlq::<&str>(Ok(())),
            Ok(MessageResult::Ack)
        ));
        assert!(matches!(
            acknowledge_after_dlq(Err("publisher unavailable")),
            Err(ConsumerError::DeadLetter(_))
        ));
    }
}
