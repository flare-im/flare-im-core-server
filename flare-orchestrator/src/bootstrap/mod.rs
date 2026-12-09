//! 应用启动器 - 负责依赖注入和服务启动

pub mod config;
use flare_im_server_runtime::error::{AnyhowContext, Result};
use tracing::info;

use flare_im_server_runtime::mq::NatsConsumerConfig;

use config::{OrchestratorConfig, OrchestratorSection};

pub mod wire;

/// 进程入口：加载配置、初始化日志后启动服务。
pub async fn run() -> Result<()> {
    let startup = flare_im_core_service_kit::config::start(OrchestratorConfig::load);
    let _tracing = startup.tracing;
    ApplicationBootstrap::run(&startup.tree, startup.config).await
}

/// 应用启动器
pub struct ApplicationBootstrap;

impl ApplicationBootstrap {
    /// 运行应用的主入口点
    pub async fn run(
        tree: &flare_im_server_runtime::config::ConfigTree,
        config: OrchestratorConfig,
    ) -> Result<()> {
        let runtime_plan = flare_im_core_service_kit::ImServiceRuntimePlan::for_service::<
            OrchestratorSection,
        >(tree, config.service.listen, config.service.metrics.as_ref());
        info!(address = %runtime_plan.address, "Server address parsed successfully");

        let consul = flare_im_core_service_kit::discovery::ConsulAgent::new();

        let context = wire::initialize(&config)
            .await
            .context("wire::initialize failed")?;

        info!("ApplicationBootstrap created successfully");

        Self::run_with_context(consul, context, runtime_plan, config).await
    }

    /// 运行服务（带应用上下文）
    async fn run_with_context(
        consul: flare_im_core_service_kit::discovery::ConsulAgent,
        context: wire::ApplicationContext,
        runtime_plan: flare_im_core_service_kit::ImServiceRuntimePlan,
        config: OrchestratorConfig,
    ) -> Result<()> {
        use flare_im_core_protocol_grpc::message::message_action_service_server::MessageActionServiceServer;
        use flare_im_core_protocol_grpc::message::message_event_service_server::MessageEventServiceServer;
        use flare_im_core_protocol_grpc::message::{
            message_user_action_service_server::MessageUserActionServiceServer,
            message_user_event_service_server::MessageUserEventServiceServer,
        };
        use flare_im_core_service_kit::staff_context::management_rpc_layer;
        use tonic::transport::Server;
        use tower::Layer;

        let address = runtime_plan.address;
        let service_name = runtime_plan.service_name.clone();
        let verifier = event_identity_verifier(&config.service)?;
        let identity_layer = event_identity_layer(verifier.clone());
        let action_context = management_rpc_layer(
            "flare.message.v1.MessageUserActionService",
            verifier.clone(),
        )?;
        let event_context =
            management_rpc_layer("flare.message.v1.MessageUserEventService", verifier)?;
        let grpc_metrics =
            flare_im_core_service_kit::metrics::GrpcMetricsLayer::new(service_name.clone());
        let action_grpc = context.message_action_grpc.clone();
        let event_execute_grpc = context.message_event_execute_grpc.clone();

        let mq_tasks = build_mq_tasks(&context).await?;

        info!(
            address = %address,
            port = %address.port(),
            "Starting Message Orchestrator gRPC service..."
        );

        let address_clone = address;
        let mut service_runtime = runtime_plan
            .service_runtime()
            .add_spawn_with_shutdown("orchestrator-grpc", move |shutdown_rx| async move {
                let user_action = action_context.layer(MessageUserActionServiceServer::new(action_grpc.clone()));
                let user_event = event_context.layer(MessageUserEventServiceServer::new(event_execute_grpc.clone()));
                let action_service =
                    identity_layer.layer(MessageActionServiceServer::new(action_grpc));
                let event_execute_service =
                    identity_layer.layer(MessageEventServiceServer::new(event_execute_grpc));

                Server::builder()
                    .layer(grpc_metrics)
                    .add_service(action_service)
                    .add_service(event_execute_service)
                    .add_service(user_action)
                    .add_service(user_event)
                    .serve_with_shutdown(address_clone, async {
                        let _ = shutdown_rx.await;
                    })
                    .await
                    .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> {
                        tracing::error!(
                            %address_clone,
                            error = %e,
                            "orchestrator gRPC listen/serve failed (常见原因: 端口已被占用 AddrInUse)"
                        );
                        Box::new(std::io::Error::new(
                            std::io::ErrorKind::AddrInUse,
                            format!(
                                "gRPC server error on {address_clone}: {e} \
                                 (若端口被占用，请先 stop_server.sh 或释放该端口)"
                            ),
                        ))
                    })
            });

        let user_sync_compensation_worker = context.user_sync_compensation_worker.clone();
        service_runtime = service_runtime.add_spawn_with_shutdown(
            "user-sync-compensation-worker",
            move |shutdown_rx| {
                run_user_sync_compensation(user_sync_compensation_worker, shutdown_rx)
            },
        );

        for task in mq_tasks {
            service_runtime = service_runtime.add_task(Box::new(task));
        }

        let metadata_clone = Some(registration_metadata(&config.service));
        let registry = config.registry;

        service_runtime
            .run_with_registration(move |addr| {
                let metadata = metadata_clone.clone();
                let service_name = service_name.clone();
                let registry = registry.clone();
                Box::pin(async move {
                    flare_im_core_service_kit::discovery::register_runtime_service(
                        &consul,
                        &registry,
                        &service_name,
                        addr,
                        metadata,
                    )
                    .await
                })
            })
            .await
            .map_err(|e| {
                flare_im_server_runtime::error::FlareError::system(format!("runtime error: {}", e))
            })
    }
}

/// 主队列消费者；Kafka 下另挂重试转发消费者。
async fn build_mq_tasks(
    context: &wire::ApplicationContext,
) -> Result<Vec<flare_im_server_runtime::mq::consumer::MqConsumerTask>> {
    let consumer_config = context.consumer_config.clone();
    let main_queue_dispatcher = context.main_queue_dispatcher.clone();
    let failure_publishers = context.failure_publishers.clone();
    let retry_forwarder_dispatcher = context.retry_forwarder_dispatcher.clone();
    let orchestrator_mq_config = context.mq.clone();
    let topics = main_queue_dispatcher.topics();
    if topics.is_empty() {
        return Err(flare_im_server_runtime::error::FlareError::system(
            "orchestrator: no JetStream topics registered on main queue dispatcher",
        ));
    }

    info!(
        topics = ?topics,
        group = %orchestrator_mq_config.consumer_group(),
        backend = %orchestrator_mq_config.mq_backend,
        "Starting Message Orchestrator MQ consumer (TOPIC_MESSAGE_MAIN)..."
    );

    let mut mq_tasks = match orchestrator_mq_config.mq_backend.as_str() {
        "kafka" => {
            flare_im_server_runtime::mq::kafka::build_kafka_consumer_tasks_with_failure_publishers(
                orchestrator_mq_config.as_ref(),
                consumer_config.clone(),
                main_queue_dispatcher,
                "orchestrator-main-queue-consumer",
                failure_publishers.clone(),
            )
            .map_err(|e| {
                flare_im_server_runtime::error::FlareError::system(format!(
                    "create orchestrator kafka consumers: {}",
                    e
                ))
            })?
        }
        "nats" => {
            flare_im_server_runtime::mq::nats::build_nats_consumer_tasks_with_failure_publishers(
                orchestrator_mq_config.as_ref(),
                consumer_config.clone(),
                main_queue_dispatcher,
                "orchestrator-main-queue-consumer",
                failure_publishers.clone(),
            )
            .await
            .map_err(|e| {
                flare_im_server_runtime::error::FlareError::system(format!(
                    "create orchestrator nats consumers: {}",
                    e
                ))
            })?
        }
        other => {
            return Err(flare_im_server_runtime::error::FlareError::system(format!(
                "unsupported mq backend: {other}"
            )));
        }
    };

    if orchestrator_mq_config.mq_backend.as_str() == "kafka"
        && let Some(dispatcher) = retry_forwarder_dispatcher
    {
        let retry_tasks =
            flare_im_server_runtime::mq::kafka::build_kafka_consumer_tasks_with_failure_publishers(
                orchestrator_mq_config.as_ref(),
                consumer_config.with_ordered(false).with_batch_size(1),
                dispatcher,
                "orchestrator-retry-forwarder",
                failure_publishers,
            )
            .map_err(|e| {
                flare_im_server_runtime::error::FlareError::system(format!(
                    "create orchestrator kafka retry-forwarder consumers: {}",
                    e
                ))
            })?;
        mq_tasks.extend(retry_tasks);
    }
    Ok(mq_tasks)
}

async fn run_user_sync_compensation(
    user_sync_compensation_worker: std::sync::Arc<
        crate::application::handlers::command::UserSyncCompensationWorker,
    >,
    mut shutdown_rx: tokio::sync::oneshot::Receiver<()>,
) -> std::result::Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let mut interval = tokio::time::interval(user_sync_compensation_worker.interval());
    loop {
        tokio::select! {
            _ = &mut shutdown_rx => {
                tracing::info!("user_sync compensation worker shutting down");
                break;
            }
            _ = interval.tick() => {
                if let Err(error) = user_sync_compensation_worker.replay_once().await {
                    tracing::warn!(error = %error, "user_sync compensation worker tick failed");
                }
            }
        }
    }
    Ok(())
}

/// 服务注册元数据：server_id 与 svid。
fn registration_metadata(
    service: &OrchestratorSection,
) -> std::collections::HashMap<String, String> {
    let mut metadata = std::collections::HashMap::new();
    if let Some(server_id) = service.server_id.as_ref() {
        metadata.insert("server_id".to_string(), server_id.to_string());
    }
    metadata.insert("svid".to_string(), service.svid.clone());
    metadata
}

/// The identity boundary of both RPC services: every call carries a signed `x-flare-ctx`
/// (verified with the Cell key set, which includes Capability's own `capability` key when
/// configured), the only source of the operator. The key is a required secret of the section.
fn event_identity_verifier(
    section: &config::OrchestratorSection,
) -> Result<flare_im_server_runtime::SignedContextVerifier> {
    let keys = flare_im_server_runtime::auth::KeySet::from_sources(
        section
            .internal_ctx_public_keys
            .as_ref()
            .map(|k| k.expose()),
        Some(section.internal_ctx_public_key.expose()),
    )
    .map_err(|e| {
        flare_im_server_runtime::error::FlareError::system(format!(
            "invalid Cell public key set for the orchestrator: {e}"
        ))
    })?
    .ok_or_else(|| {
        flare_im_server_runtime::error::FlareError::system(
            "services.orchestrator.internal_ctx_public_key is required",
        )
    })?;
    Ok(flare_im_server_runtime::SignedContextVerifier::from_key_set(keys))
}

fn event_identity_layer(
    verifier: flare_im_server_runtime::SignedContextVerifier,
) -> flare_im_server_runtime::SignedIdentityLayer {
    use flare_im_server_runtime::SignedActorType;
    flare_im_server_runtime::SignedIdentityLayer::new(verifier).allow_actor_types([
        SignedActorType::User,
        SignedActorType::AppAdmin,
        SignedActorType::Service,
        SignedActorType::System,
    ])
}
