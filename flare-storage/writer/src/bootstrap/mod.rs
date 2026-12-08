//! 服务模块 - 包含服务启动、注册和管理相关功能

pub mod config;
use flare_im_server_runtime::error::Result;
use tracing::info;

mod wire;

pub use wire::ApplicationContext;

/// 进程入口：加载配置、初始化日志后启动服务。
pub async fn run() -> Result<()> {
    let startup = flare_im_core_service_kit::config::start(config::StorageWriterConfig::load);
    let runtime = flare_im_core_service_kit::runtime::background_runtime_for::<
        config::StorageWriterSection,
    >(startup.config.metrics.as_ref());
    let context = self::wire::initialize(startup.config).await?;
    info!("ApplicationBootstrap created successfully");
    let result = ApplicationBootstrap::run_with_runtime(context, runtime).await;
    drop(startup.tracing);
    result
}

/// 应用启动器
pub struct ApplicationBootstrap;

impl ApplicationBootstrap {
    async fn run_with_runtime(
        context: ApplicationContext,
        mut runtime: flare_im_server_runtime::lifecycle::ServiceRuntime,
    ) -> Result<()> {
        info!(backend = %context.config.mq_backend, "Starting Storage Writer (MQ consumer via ServiceRuntime)");

        if let Some((pool, publisher)) = context.audit_delivery {
            runtime = runtime.add_spawn_with_shutdown(
                "writer-audit-delivery",
                move |shutdown| async move {
                    publisher
                        .run_durable(pool, async {
                            let _ = shutdown.await;
                        })
                        .await;
                    Ok(())
                },
            );
        }
        let usage = context.usage;
        runtime = runtime.add_spawn_with_shutdown("storage-writer-usage", move |shutdown_rx| {
            usage.run(shutdown_rx)
        });
        let (ledger, metrics) = (context.idempotency_ledger, context.metrics);
        runtime = runtime.add_spawn_with_shutdown(
            "storage-writer-idempotency-ledger-retention",
            move |shutdown_rx| async move {
                crate::infrastructure::postgres_write::idempotency_ledger_retention::run_retention(
                    ledger,
                    Some(metrics),
                    Default::default(),
                    shutdown_rx,
                )
                .await;
                Ok(())
            },
        );

        let tasks = build_consumer_tasks(
            &context.config,
            &context.consumer_config,
            &context.dispatcher,
            &context.failure_publishers,
            context.retry_forwarder_dispatcher.clone(),
        )
        .await?;

        for task in tasks {
            runtime = runtime.add_task(Box::new(task));
        }

        runtime
            .run()
            .await
            .map_err(flare_im_server_runtime::error::FlareError::from)
    }
}

/// 主消费者；Kafka 下另挂重试转发消费者。
async fn build_consumer_tasks(
    config: &config::StorageWriterConfig,
    consumer_config: &flare_im_server_runtime::mq::consumer::ConsumerConfig,
    dispatcher: &std::sync::Arc<dyn flare_im_server_runtime::mq::consumer::dispatcher::Dispatcher>,
    failure_publishers: &flare_im_server_runtime::mq::consumer::ConsumerFailurePublishers,
    retry_forwarder_dispatcher: Option<
        std::sync::Arc<dyn flare_im_server_runtime::mq::consumer::dispatcher::Dispatcher>,
    >,
) -> Result<Vec<flare_im_server_runtime::mq::consumer::MqConsumerTask>> {
    let mut tasks = match config.mq_backend.as_str() {
        "kafka" => {
            flare_im_server_runtime::mq::kafka::build_kafka_consumer_tasks_with_failure_publishers(
                config,
                consumer_config.clone(),
                dispatcher.clone(),
                "storage-kafka-consumer",
                failure_publishers.clone(),
            )
            .map_err(|e| {
                flare_im_server_runtime::error::FlareError::system(format!(
                    "create storage-writer kafka consumers: {}",
                    e
                ))
            })?
        }
        "nats" => {
            flare_im_server_runtime::mq::nats::build_nats_consumer_tasks_with_failure_publishers(
                config,
                consumer_config.clone(),
                dispatcher.clone(),
                "storage-nats-consumer",
                failure_publishers.clone(),
            )
            .await
            .map_err(|e| {
                flare_im_server_runtime::error::FlareError::system(format!(
                    "create storage-writer nats consumers: {}",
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

    if config.mq_backend.as_str() == "kafka"
        && let Some(dispatcher) = retry_forwarder_dispatcher
    {
        let retry_tasks =
            flare_im_server_runtime::mq::kafka::build_kafka_consumer_tasks_with_failure_publishers(
                config,
                consumer_config
                    .clone()
                    .with_ordered(false)
                    .with_batch_size(1),
                dispatcher,
                "storage-retry-forwarder",
                failure_publishers.clone(),
            )
            .map_err(|e| {
                flare_im_server_runtime::error::FlareError::system(format!(
                    "create storage-writer kafka retry-forwarder consumers: {}",
                    e
                ))
            })?;
        tasks.extend(retry_tasks);
    }
    Ok(tasks)
}
