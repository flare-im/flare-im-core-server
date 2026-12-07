//! 在线推送消费者：解码 `TOPIC_PUSH_ONLINE` 上的 PushTask，交给在线推送用例，把结论映射成
//! ack / nack。合并、并发与死信的决定都在 [`OnlinePushCommandHandler`] 里。

use std::sync::Arc;

use flare_im_core_contracts::event::decode_push_task;
use flare_im_server_runtime::mq::consumer::{
    ConsumerError, Message, MessageHandler, MessageResult,
};
use tracing::instrument;

use super::push_task_convert::online_push;
use crate::application::handlers::command::online_push::{OnlinePushCommandHandler, OnlineTask};
use crate::application::handlers::command::push_settlement::{DeadLetterFailed, Settlement};

/// 在线推送消费者处理器
pub struct OnlinePushHandler {
    handler: Arc<OnlinePushCommandHandler>,
}

fn online_task(message: Message) -> Result<OnlineTask, ConsumerError> {
    let task = decode_push_task(message.payload.as_slice())
        .map_err(|e| ConsumerError::Deserialization(format!("PushTask: {}", e)))?;
    Ok(OnlineTask {
        push: online_push(&task),
        ctx: message.context.ctx,
        retry_count: message.context.retry_count,
        payload: message.payload,
        task,
    })
}

pub(super) fn message_result(settlement: Settlement) -> MessageResult {
    match settlement {
        Settlement::Ack => MessageResult::Ack,
        Settlement::Nack => MessageResult::Nack,
    }
}

pub(super) fn dead_letter_error(error: DeadLetterFailed) -> ConsumerError {
    ConsumerError::DeadLetter(error.0)
}

#[async_trait::async_trait]
impl MessageHandler for OnlinePushHandler {
    #[instrument(skip(self), fields(
        topic = %message.context.topic,
        partition = message.context.partition,
        offset = message.context.offset,
    ))]
    async fn handle(&self, message: Message) -> Result<MessageResult, ConsumerError> {
        let task = online_task(message)?;
        self.handler
            .handle(task)
            .await
            .map(message_result)
            .map_err(dead_letter_error)
    }

    async fn handle_batch(
        &self,
        messages: Vec<Message>,
    ) -> Result<Vec<MessageResult>, ConsumerError> {
        let tasks = messages
            .into_iter()
            .map(online_task)
            .collect::<Result<Vec<_>, _>>()?;
        let settlements = self
            .handler
            .handle_batch(tasks)
            .await
            .map_err(dead_letter_error)?;
        Ok(settlements.into_iter().map(message_result).collect())
    }

    fn supports_batch(&self) -> bool {
        true
    }

    fn name(&self) -> &str {
        "push-online-handler"
    }
}

/// 在线推送消费者工厂
pub struct OnlinePushConsumerFactory;

impl OnlinePushConsumerFactory {
    pub fn create_handler(handler: Arc<OnlinePushCommandHandler>) -> Arc<dyn MessageHandler> {
        Arc::new(OnlinePushHandler { handler })
    }
}

/// W6-S2 F4 复审：Access Gateway 停机或重启期间，推送经生产的消费运行时、推送消费者配置、
/// 记录认证与在线推送 handler 走完整条重投路径。broker 用虚拟时钟模拟 JetStream：NAK 带
/// 延迟时到期后再投，不带延迟时立即重投；`retry_count` 与真实 fetcher 一样是投递次数减一；
/// 一条消息未确认前不会再投。
#[cfg(test)]
mod redelivery_tests {
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use flare_im_core_protocol_grpc::access_gateway::access_gateway_service_server::{
        AccessGatewayService, AccessGatewayServiceServer,
    };
    use flare_im_core_protocol_grpc::access_gateway::{
        DeliverToConversationRequest, GetUserConnectionsRequest, GetUserConnectionsResponse,
        PushAckRequest, PushAckResponse, PushCapabilityRequest, PushCustomRequest,
        PushEventRequest, PushNotificationRequest, PushNotificationResponse, PushResponse,
        RelayRealtimeControlRequest,
    };
    use flare_im_core_service_kit::gateway::{GatewayRouter, GatewayRouterConfig};
    use flare_im_core_service_kit::push_delivery::{
        AttestedRecordHandler, BrokerRecordIdentity, PushDeliveryMode,
    };
    use flare_im_server_runtime::mq::consumer::{
        ConsumerConfig, ConsumerRuntime, DeadLetterPublisher, Dispatcher, FailureContext,
        MessageAck, MessageFetcher, TopicDispatcher,
    };
    use tokio::sync::oneshot;
    use tonic::{Request, Response, Status};

    use flare_im_core_contracts::domain::push_task::{PushTask, PushTaskPayloadKind};
    use flare_im_core_contracts::event::encode_push_task;
    use flare_im_core_protocol_grpc::access_gateway::PushMessageRequest;
    use flare_im_core_protocol_grpc_types::common::Message as ProtoMessage;
    use flare_im_server_runtime::Context;
    use flare_im_server_runtime::mq::consumer::{ContentType, MessageContext};
    use prost::Message as _;

    use super::*;
    use crate::application::GatewayPushExecutor;
    use crate::bootstrap::config::{
        PUSH_DELIVERY_MAX_RETRIES, push_consumer_config, push_delivery_retry_backoff,
    };
    use crate::infrastructure::adapters::dlq_publisher_mq::DlqPublisher;

    /// 记录死信发布次数的假 producer。
    #[derive(Default)]
    struct CountingProducer {
        sends: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl flare_im_server_runtime::mq::producer::Producer for CountingProducer {
        async fn send(
            &self,
            _ctx: &flare_im_core_contracts::Ctx,
            _topic: &str,
            _key: Option<&str>,
            _payload: Vec<u8>,
            _headers: Option<std::collections::HashMap<String, String>>,
        ) -> std::result::Result<(), flare_im_server_runtime::mq::producer::ProducerError> {
            self.sends.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }

        async fn send_batch(
            &self,
            _ctx: &flare_im_core_contracts::Ctx,
            _messages: Vec<flare_im_server_runtime::mq::producer::ProducerMessage>,
        ) -> std::result::Result<(), flare_im_server_runtime::mq::producer::ProducerError> {
            Ok(())
        }

        fn name(&self) -> &str {
            "counting-producer"
        }
    }

    /// 一条在线消息任务的 broker 记录。
    fn message_record(user_id: &str, server_id: &str) -> Message {
        let request = PushMessageRequest {
            user_ids: vec![user_id.to_string()],
            messages: vec![ProtoMessage {
                server_id: server_id.to_string(),
                conversation_id: "conv-1".to_string(),
                ..Default::default()
            }],
            options: None,
        };
        let envelope = PushTask {
            user_id: user_id.to_string(),
            message_id: server_id.to_string(),
            conversation_id: "conv-1".to_string(),
            app_id: "app-1".to_string(),
            priority: 5,
            push_payload: request.encode_to_vec(),
            payload_kind: PushTaskPayloadKind::Message,
            ..Default::default()
        };
        let ctx = Arc::new(Context::with_request_id(format!("req-{server_id}")));
        Message::new(
            encode_push_task(&envelope),
            ContentType::Protobuf,
            MessageContext::new(ctx, "push.online".to_string()).with_key(user_id.to_string()),
        )
    }

    const APP: &str = "app-1";

    #[derive(Default)]
    struct BrokerState {
        /// 虚拟时钟：取到一条到期的投递时推进到它的到期时刻。
        now: Duration,
        /// 待投递：(到期时刻, retry_count)。
        pending: Vec<(Duration, u32)>,
        in_flight: bool,
        deliveries: Vec<(Duration, u32)>,
        naks: Vec<Option<Duration>>,
        acked_at: Option<Duration>,
        termed_at: Option<Duration>,
        dead_letters: Vec<(Duration, u32)>,
    }

    #[derive(Default)]
    struct SimBroker {
        state: Mutex<BrokerState>,
    }

    impl SimBroker {
        fn state(&self) -> std::sync::MutexGuard<'_, BrokerState> {
            self.state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
        }

        fn settled(&self) -> bool {
            let state = self.state();
            state.acked_at.is_some() || state.termed_at.is_some()
        }

        fn redeliver(&self, delay: Option<Duration>, retry_count: u32) {
            let mut state = self.state();
            let due = state.now + delay.unwrap_or_default();
            state.pending.push((due, retry_count + 1));
            state.naks.push(delay);
            state.in_flight = false;
        }
    }

    struct SimAck {
        broker: Arc<SimBroker>,
        retry_count: u32,
    }

    #[async_trait::async_trait]
    impl MessageAck for SimAck {
        async fn ack(&self) -> std::result::Result<(), ConsumerError> {
            let mut state = self.broker.state();
            state.acked_at = Some(state.now);
            state.in_flight = false;
            Ok(())
        }

        async fn nack(&self) -> std::result::Result<(), ConsumerError> {
            self.broker.redeliver(None, self.retry_count);
            Ok(())
        }

        async fn nack_with_delay(&self, delay: Duration) -> std::result::Result<(), ConsumerError> {
            self.broker.redeliver(Some(delay), self.retry_count);
            Ok(())
        }

        async fn term(&self) -> std::result::Result<(), ConsumerError> {
            let mut state = self.broker.state();
            state.termed_at = Some(state.now);
            state.in_flight = false;
            Ok(())
        }
    }

    /// 运行时的死信发布器（生产里投到 `flare.im.dlq.push-delivery`），记下虚拟时刻。
    struct SimDeadLetters {
        broker: Arc<SimBroker>,
    }

    #[async_trait::async_trait]
    impl DeadLetterPublisher for SimDeadLetters {
        async fn publish_dead_letter(
            &self,
            _message: &Message,
            failure: FailureContext,
        ) -> std::result::Result<(), ConsumerError> {
            let mut state = self.broker.state();
            let now = state.now;
            state.dead_letters.push((now, failure.retry_count));
            Ok(())
        }
    }

    /// 到虚拟时刻 `at` 时在 `addr` 上把网关拉起来（模拟 core 重启后网关恢复监听）。
    struct GatewayRestart {
        at: Duration,
        addr: std::net::SocketAddr,
        gateway: FakeGateway,
        stop: Option<oneshot::Sender<()>>,
    }

    struct SimFetcher {
        broker: Arc<SimBroker>,
        template: Message,
        restart: Option<GatewayRestart>,
    }

    #[async_trait::async_trait]
    impl MessageFetcher for SimFetcher {
        async fn fetch(&mut self) -> std::result::Result<Option<Message>, ConsumerError> {
            let retry_count = {
                let mut state = self.broker.state();
                if state.in_flight || state.pending.is_empty() {
                    return Ok(None);
                }
                state.pending.sort();
                let (due, retry_count) = state.pending.remove(0);
                state.now = state.now.max(due);
                let now = state.now;
                state.deliveries.push((now, retry_count));
                state.in_flight = true;
                retry_count
            };
            let now = self.broker.state().now;
            if let Some(restart) = self.restart.as_mut()
                && restart.stop.is_none()
                && now >= restart.at
            {
                restart.stop = Some(start_gateway(restart.addr, restart.gateway.clone()).await);
            }
            let mut message = self.template.clone();
            message.context.retry_count = retry_count;
            let ack: Arc<dyn MessageAck> = Arc::new(SimAck {
                broker: self.broker.clone(),
                retry_count,
            });
            Ok(Some(message.with_ack_handle(ack)))
        }
    }

    #[derive(Clone, Default)]
    struct FakeGateway {
        deliveries: Arc<AtomicUsize>,
    }

    #[tonic::async_trait]
    impl AccessGatewayService for FakeGateway {
        async fn push_message(
            &self,
            _request: Request<PushMessageRequest>,
        ) -> std::result::Result<Response<PushResponse>, Status> {
            Err(Status::unimplemented("not used"))
        }
        async fn push_event(
            &self,
            _request: Request<PushEventRequest>,
        ) -> std::result::Result<Response<PushResponse>, Status> {
            Err(Status::unimplemented("not used"))
        }
        async fn push_notification(
            &self,
            _request: Request<PushNotificationRequest>,
        ) -> std::result::Result<Response<PushNotificationResponse>, Status> {
            Err(Status::unimplemented("not used"))
        }
        async fn push_ack(
            &self,
            _request: Request<PushAckRequest>,
        ) -> std::result::Result<Response<PushAckResponse>, Status> {
            Err(Status::unimplemented("not used"))
        }
        async fn push_custom(
            &self,
            _request: Request<PushCustomRequest>,
        ) -> std::result::Result<Response<PushResponse>, Status> {
            Err(Status::unimplemented("not used"))
        }
        async fn push_capability(
            &self,
            _request: Request<PushCapabilityRequest>,
        ) -> std::result::Result<Response<PushResponse>, Status> {
            Err(Status::unimplemented("not used"))
        }
        async fn deliver_to_conversation(
            &self,
            _request: Request<DeliverToConversationRequest>,
        ) -> std::result::Result<Response<PushResponse>, Status> {
            self.deliveries.fetch_add(1, Ordering::SeqCst);
            Ok(Response::new(PushResponse::default()))
        }
        async fn get_user_connections(
            &self,
            _request: Request<GetUserConnectionsRequest>,
        ) -> std::result::Result<Response<GetUserConnectionsResponse>, Status> {
            Err(Status::unimplemented("not used"))
        }
        async fn relay_realtime_control(
            &self,
            _request: Request<RelayRealtimeControlRequest>,
        ) -> std::result::Result<Response<PushResponse>, Status> {
            Err(Status::unimplemented("not used"))
        }
    }

    async fn start_gateway(
        addr: std::net::SocketAddr,
        gateway: FakeGateway,
    ) -> oneshot::Sender<()> {
        let listener = tokio::net::TcpListener::bind(addr)
            .await
            .expect("re-bind the gateway port");
        let (stop, stop_rx) = oneshot::channel::<()>();
        tokio::spawn(async move {
            let _ = tonic::transport::Server::builder()
                .add_service(AccessGatewayServiceServer::new(gateway))
                .serve_with_incoming_shutdown(
                    tonic::transport::server::TcpIncoming::from(listener),
                    async {
                        let _ = stop_rx.await;
                    },
                )
                .await;
        });
        stop
    }

    fn key_pair() -> (String, String) {
        use base64::Engine as _;
        use ed25519_dalek::pkcs8::{EncodePrivateKey, EncodePublicKey};
        // 固定种子的测试密钥，只用于本进程内的签名与校验。
        let key = ed25519_dalek::SigningKey::from_bytes(&[7u8; 32]);
        let private = key
            .to_pkcs8_pem(Default::default())
            .expect("private pem")
            .to_string();
        let public = key
            .verifying_key()
            .to_public_key_pem(Default::default())
            .expect("public pem");
        let b64 = base64::engine::general_purpose::STANDARD;
        (b64.encode(private), b64.encode(public))
    }

    struct Outcome {
        deliveries: Vec<(Duration, u32)>,
        naks: Vec<Option<Duration>>,
        acked_at: Option<Duration>,
        dead_letters: Vec<(Duration, u32)>,
        handler_dlq: usize,
        gateway_deliveries: usize,
    }

    /// 网关地址上没有监听者（停机中）；`restart_at` 为 `Some` 时到该虚拟时刻重新拉起网关。
    async fn run_push_through_gateway_outage(
        consumer: ConsumerConfig,
        restart_at: Option<Duration>,
    ) -> Outcome {
        let addr = {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            listener.local_addr().unwrap()
        };
        let router = GatewayRouter::new(GatewayRouterConfig {
            connection_timeout_ms: 1_000,
            static_fallback_endpoint: Some(format!("http://{addr}")),
            ..Default::default()
        });
        let online =
            crate::infrastructure::adapters::online_client_grpc::OnlineServiceClient::from_channel(
                tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
                    .unwrap()
                    .connect_lazy(),
            );
        let handler_dlq = Arc::new(CountingProducer::default());
        let online_handler = OnlinePushConsumerFactory::create_handler(Arc::new(
            OnlinePushCommandHandler::new(Arc::new(GatewayPushExecutor::new(
                Arc::new(online),
                Arc::new(crate::infrastructure::adapters::gateway_delivery_grpc::GatewayRouterDelivery::new(
                    router,
                )),
            )),
            Arc::new(DlqPublisher::from_producer(
                handler_dlq.clone(),
                "flare.im.dlq.push",
            ))),
        ));
        let (private, public) = key_pair();
        let identity = BrokerRecordIdentity::new(
            PushDeliveryMode::BrokerIsolated,
            "flare-push-worker",
            Some(&private),
            Some(&public),
        )
        .expect("record identity");
        let topic = flare_im_core_contracts::constants::topics::TOPIC_PUSH_ONLINE.to_string();
        let mut dispatcher = TopicDispatcher::new();
        Dispatcher::register(
            &mut dispatcher,
            topic.clone(),
            Arc::new(AttestedRecordHandler::new(identity, online_handler)),
        )
        .unwrap();

        let mut template = message_record("bob", "m1");
        template.context.topic = topic;
        template.context.ctx = Arc::new(template.context.ctx.with_app_id(APP));

        let broker = Arc::new(SimBroker::default());
        broker.state().pending.push((Duration::ZERO, 0));
        let gateway = FakeGateway::default();
        let mut fetcher = SimFetcher {
            broker: broker.clone(),
            template,
            restart: restart_at.map(|at| GatewayRestart {
                at,
                addr,
                gateway: gateway.clone(),
                stop: None,
            }),
        };
        let runtime = ConsumerRuntime::new(consumer, Arc::new(dispatcher))
            .with_dead_letter_publisher(Arc::new(SimDeadLetters {
                broker: broker.clone(),
            }));
        let (shutdown, shutdown_rx) = oneshot::channel();
        let consumer_task = tokio::spawn(async move {
            let result = runtime.run_with_shutdown(&mut fetcher, shutdown_rx).await;
            if let Some(stop) = fetcher.restart.and_then(|restart| restart.stop) {
                let _ = stop.send(());
            }
            result
        });
        let started = std::time::Instant::now();
        while !broker.settled() && started.elapsed() < Duration::from_secs(20) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let _ = shutdown.send(());
        consumer_task
            .await
            .expect("consumer task")
            .expect("consumer runtime");

        let state = broker.state();
        Outcome {
            deliveries: state.deliveries.clone(),
            naks: state.naks.clone(),
            acked_at: state.acked_at,
            dead_letters: state.dead_letters.clone(),
            handler_dlq: handler_dlq.sends.load(Ordering::SeqCst),
            gateway_deliveries: gateway.deliveries.load(Ordering::SeqCst),
        }
    }

    /// 网关一直不回来：重投按退避摊开，DLQ 只在全部重试用完、跨过整个窗口之后出现。
    #[tokio::test]
    async fn a_push_during_a_long_gateway_outage_backs_off_before_dead_lettering() {
        let backoff = push_delivery_retry_backoff();
        let window = backoff.total_for(PUSH_DELIVERY_MAX_RETRIES);
        let outcome = run_push_through_gateway_outage(push_consumer_config(64, 50), None).await;
        println!(
            "deliveries {:?}\nnaks {:?}\ndead letters {:?}",
            outcome.deliveries, outcome.naks, outcome.dead_letters
        );

        let attempts = PUSH_DELIVERY_MAX_RETRIES as usize + 1;
        assert_eq!(outcome.deliveries.len(), attempts);
        assert_eq!(outcome.naks.len(), attempts - 1);
        for (retry_count, delay) in outcome.naks.iter().enumerate() {
            let expected = backoff.delay_for(retry_count as u32);
            assert_eq!(*delay, Some(expected), "retry {retry_count}");
            assert!(expected > Duration::ZERO);
        }
        for pair in outcome.deliveries.windows(2) {
            let ((earlier, retry), (later, next_retry)) = (pair[0], pair[1]);
            assert_eq!(next_retry, retry + 1);
            assert_eq!(later - earlier, backoff.delay_for(retry));
        }
        assert_eq!(
            outcome.dead_letters,
            vec![(window, PUSH_DELIVERY_MAX_RETRIES)],
            "exactly one dead letter, only after the whole retry window"
        );
        assert!(window >= Duration::from_secs(120), "{window:?}");
        assert_eq!(
            outcome.handler_dlq, 0,
            "a transient failure never takes the handler DLQ"
        );
        assert_eq!(outcome.acked_at, None);
    }

    /// 网关在窗口内恢复（core 重启约 16 s）：推送在恢复后的下一次重投送达，不进任何 DLQ。
    #[tokio::test]
    async fn a_push_during_a_gateway_restart_is_delivered_after_the_restart() {
        let backoff = push_delivery_retry_backoff();
        let restart_at = Duration::from_secs(16);
        let outcome =
            run_push_through_gateway_outage(push_consumer_config(64, 50), Some(restart_at)).await;
        println!(
            "deliveries {:?}\nnaks {:?}\nacked at {:?}",
            outcome.deliveries, outcome.naks, outcome.acked_at
        );

        let acked_at = outcome
            .acked_at
            .expect("delivered once the gateway is back");
        assert!(acked_at >= restart_at);
        // 恢复后最迟一个退避上限内送达。
        assert!(
            acked_at - restart_at <= backoff.delay_for(u32::MAX),
            "{acked_at:?}"
        );
        assert!(
            outcome.dead_letters.is_empty(),
            "{:?}",
            outcome.dead_letters
        );
        assert_eq!(outcome.handler_dlq, 0);
        assert_eq!(outcome.gateway_deliveries, 1);
        assert!(
            outcome
                .naks
                .iter()
                .all(|delay| delay.is_some_and(|d| d > Duration::ZERO))
        );
    }
}
