pub mod config;
pub mod consumer_lanes;
mod mobile_credentials;
pub mod wire;

use flare_im_core_contracts::service_names::PUSH_WORKER;
use flare_im_server_runtime::error::Result;
use tracing::info;

use self::consumer_lanes::LaneBrokerSettings;
use self::wire::ApplicationContext;

/// 进程入口：初始化日志后启动服务。
pub async fn run() -> Result<()> {
    let _tracing = flare_im_core_service_kit::tracing::init_tracing_from_config(None)?;
    ApplicationBootstrap::run().await
}

pub struct ApplicationBootstrap;

impl ApplicationBootstrap {
    pub async fn run() -> Result<()> {
        let app_config = flare_im_core_service_kit::load_app_config_from_env();
        // Decide on the effective broker configuration before any consumer connects.
        let mode = require_delivery_provenance(&crate::bootstrap::config::PushWorkerConfig::load(
            app_config,
        )?)?;
        let service_config = app_config.push_worker_service();
        let runtime = flare_im_core_service_kit::build_background_service_runtime(
            app_config,
            &service_config.runtime,
            PUSH_WORKER,
        )?;
        let consul = flare_im_core_service_kit::discovery::ConsulAgent::new();
        let ctx = wire::initialize(app_config, &consul, mode).await?;
        Self::run_with_runtime(ctx, runtime).await
    }

    pub async fn run_with_context(context: ApplicationContext) -> Result<()> {
        require_delivery_provenance(&context.config)?;
        Self::run_with_runtime(
            context,
            flare_im_core_service_kit::background_service_runtime(PUSH_WORKER),
        )
        .await
    }

    async fn run_with_runtime(
        context: ApplicationContext,
        mut runtime: flare_im_server_runtime_lifecycle::ServiceRuntime,
    ) -> Result<()> {
        info!(
            "Starting Push Worker (push-online, push-offline, push-offline-group, push-offline-bulk) via ServiceRuntime..."
        );

        let usage = context.usage;
        runtime = runtime.add_spawn_with_shutdown("push-worker-usage", move |shutdown_rx| {
            usage.run(shutdown_rx)
        });

        // 厂商限流时攒下的提示：厂商恢复后每台设备交还一条。停机时还攒着的丢掉（消息打开即同步）。
        if let Some(coalescer) = context.digest_coalescer {
            runtime = runtime.add_spawn_with_shutdown("push-worker-digest", move |shutdown_rx| {
                coalescer.run(shutdown_rx)
            });
        }

        if context.config.metrics.enabled {
            let metrics_config = context.config.metrics.clone();
            runtime = runtime.add_spawn_with_shutdown(
                "push-worker-metrics",
                move |shutdown_rx| async move {
                    flare_im_core_service_kit::metrics::serve_prometheus_metrics(
                        metrics_config,
                        shutdown_rx,
                    )
                    .await
                },
            );
        }

        // 每个主题一个消费者，各用自己的消费组与并发（见 `consumer_lanes`）。
        for lane in context.consumers {
            let settings = LaneBrokerSettings::new(context.config.clone(), &lane.spec);
            let tasks = match context.config.mq_backend.as_str() {
                "kafka" => flare_im_server_runtime::mq::kafka::build_kafka_consumer_tasks(
                    &settings,
                    lane.consumer_config,
                    lane.dispatcher.clone(),
                    lane.spec.name,
                )
                .map_err(|e| {
                    flare_im_server_runtime::error::FlareError::system(format!(
                        "create push-worker kafka consumer {}: {}",
                        lane.spec.name, e
                    ))
                })?,
                // 接通死信:处理失败/毒消息投到独立死信流 flare.im.dlq.push-delivery,不再无限重投。
                "nats" => flare_im_server_runtime::mq::nats::build_nats_consumer_tasks_with_dlq(
                    &settings,
                    lane.consumer_config,
                    lane.dispatcher.clone(),
                    lane.spec.name,
                    "flare.im.dlq.push-delivery",
                )
                .await
                .map_err(|e| {
                    flare_im_server_runtime::error::FlareError::system(format!(
                        "create push-worker nats consumer {}: {}",
                        lane.spec.name, e
                    ))
                })?,
                other => {
                    return Err(flare_im_server_runtime::error::FlareError::system(format!(
                        "unsupported mq backend: {other}"
                    )));
                }
            };
            for task in tasks {
                runtime = runtime.add_task(Box::new(task));
            }
        }

        runtime
            .run()
            .await
            .map_err(flare_im_server_runtime::error::FlareError::from)
    }
}

const PROVENANCE_ENV: &str = "FLARE_CORE_PUSH_WORKER_EVENT_PROVENANCE_MODE";

/// Refuse to consume until the deployment states how forged broker records are
/// excluded; see `flare_im_core_service_kit::push_delivery`. Runs before any consumer
/// or DLQ publisher exists, so a refused start leaves the broker backlog intact.
fn require_delivery_provenance(
    config: &crate::bootstrap::config::PushWorkerConfig,
) -> Result<flare_im_core_service_kit::push_delivery::PushDeliveryMode> {
    flare_im_core_service_kit::push_delivery::require_push_delivery(
        "Push Worker",
        PROVENANCE_ENV,
        std::env::var(PROVENANCE_ENV).ok().as_deref(),
        flare_im_core_service_kit::push_delivery::BrokerEndpoint {
            backend: &config.mq_backend,
            nats_url: &config.jetstream_url,
        },
    )
}

#[cfg(test)]
mod provenance_gate_tests {
    use super::*;
    use flare_im_server_runtime::error::ErrorCode;

    /// The default deployment keeps Push paused; the refusal happens before
    /// wiring, i.e. before any broker consumer or DLQ publisher exists.
    #[tokio::test]
    async fn bootstrap_refuses_without_a_provenance_mode() {
        if std::env::var(PROVENANCE_ENV).is_ok() {
            return;
        }
        let error = ApplicationBootstrap::run().await.unwrap_err();
        assert_eq!(error.code(), Some(ErrorCode::ServiceUnavailable));
        assert!(error.to_string().contains("Push Worker is paused"));
    }
}
