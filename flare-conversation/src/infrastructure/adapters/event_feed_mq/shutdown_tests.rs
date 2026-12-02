//! 消费循环必须响应停机信号（W6-S2 F6）。

use std::sync::Mutex as StdMutex;
use std::time::Instant;

use flare_im_server_runtime::context::Context;
use flare_im_server_runtime::mq::consumer::{ConsumerError, ContentType, MessageContext};

use super::*;

/// 先交出 `queued` 里的消息，之后的拉取永远等不到消息（空闲的 JetStream 拉取）。
struct ScriptedFetcher {
    queued: Vec<MqMessage>,
}

#[async_trait::async_trait]
impl MessageFetcher for ScriptedFetcher {
    async fn fetch(&mut self) -> std::result::Result<Option<MqMessage>, ConsumerError> {
        match self.queued.pop() {
            Some(message) => Ok(Some(message)),
            None => std::future::pending().await,
        }
    }
}

fn fetcher(queued: Vec<MqMessage>) -> tokio::sync::Mutex<Box<dyn MessageFetcher + Send>> {
    tokio::sync::Mutex::new(Box::new(ScriptedFetcher { queued }))
}

fn message() -> MqMessage {
    MqMessage::new(
        b"payload".to_vec(),
        ContentType::Protobuf,
        MessageContext::new(
            Arc::new(Context::with_request_id("req-1")),
            TOPIC_MESSAGE_EVENTS.to_string(),
        ),
    )
}

#[tokio::test]
async fn an_idle_loop_stops_as_soon_as_shutdown_fires() {
    let fetcher = fetcher(Vec::new());
    let (stop, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let started = Instant::now();
    let stopper = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let _ = stop.send(());
    });
    tokio::time::timeout(
        Duration::from_secs(3),
        consume_until(
            "test",
            &fetcher,
            async {
                let _ = stop_rx.await;
            },
            |_message| async {},
        ),
    )
    .await
    .expect("consumer loop ignored the shutdown signal");
    stopper.await.unwrap();
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_millis(500),
        "stopped after {elapsed:?}"
    );
}

#[tokio::test]
async fn a_message_in_hand_is_finished_before_the_loop_stops() {
    let fetcher = fetcher(vec![message()]);
    let shutdown = Arc::new(tokio::sync::Notify::new());
    let handled = Arc::new(StdMutex::new(Vec::new()));
    let wait = Arc::clone(&shutdown);
    tokio::time::timeout(
        Duration::from_secs(3),
        consume_until(
            "test",
            &fetcher,
            async move { wait.notified().await },
            |message| {
                let shutdown = Arc::clone(&shutdown);
                let handled = Arc::clone(&handled);
                async move {
                    // 停机信号在处理途中到达。
                    shutdown.notify_one();
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    handled.lock().unwrap().push(message.payload);
                }
            },
        ),
    )
    .await
    .expect("consumer loop ignored the shutdown signal");
    assert_eq!(*handled.lock().unwrap(), vec![b"payload".to_vec()]);
}
