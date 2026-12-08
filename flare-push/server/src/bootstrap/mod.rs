pub mod config;
pub mod wire;

use flare_im_server_runtime::error::Result;
use tracing::info;

use self::config::{PushServerConfig, PushServerSection};
use self::wire::ApplicationContext;

/// 进程入口：加载配置、初始化日志后启动服务。
pub async fn run() -> Result<()> {
    let startup = flare_im_core_service_kit::config::start(PushServerConfig::load);
    ApplicationBootstrap::run(startup.config).await
}

pub struct ApplicationBootstrap;

impl ApplicationBootstrap {
    pub async fn run(config: PushServerConfig) -> Result<()> {
        // Decide on the effective broker configuration before any consumer connects.
        let mode = require_delivery_provenance(&config)?;
        let runtime = flare_im_core_service_kit::runtime::background_runtime_for::<PushServerSection>(
            config.metrics.as_ref(),
        );
        let consul = flare_im_core_service_kit::discovery::ConsulAgent::new();
        let ctx = wire::initialize(config, &consul, mode).await?;
        Self::run_with_runtime(ctx, runtime).await
    }

    pub async fn run_with_context(context: ApplicationContext) -> Result<()> {
        require_delivery_provenance(&context.config)?;
        Self::run_with_runtime(
            context,
            flare_im_core_service_kit::runtime::background_runtime_for::<PushServerSection>(None),
        )
        .await
    }

    async fn run_with_runtime(
        context: ApplicationContext,
        mut runtime: flare_im_server_runtime::lifecycle::ServiceRuntime,
    ) -> Result<()> {
        info!(
            "Starting Push Server (push-request -> push-online/push-offline) via ServiceRuntime..."
        );

        let tasks = match context.config.mq_backend.as_str() {
            "kafka" => flare_im_server_runtime::mq::kafka::build_kafka_consumer_tasks(
                context.config.as_ref(),
                context.consumer_config,
                context.dispatcher.clone(),
                "push-server-consumer",
            )
            .map_err(|e| {
                flare_im_server_runtime::error::FlareError::system(format!(
                    "create push-server kafka consumers: {}",
                    e
                ))
            })?,
            // 接通死信:处理失败/毒消息投到独立死信流 flare.im.dlq.push-server,不再无限重投。
            "nats" => flare_im_server_runtime::mq::nats::build_nats_consumer_tasks_with_dlq(
                context.config.as_ref(),
                context.consumer_config,
                context.dispatcher.clone(),
                "push-server-consumer",
                "flare.im.dlq.push-server",
            )
            .await
            .map_err(|e| {
                flare_im_server_runtime::error::FlareError::system(format!(
                    "create push-server nats consumers: {}",
                    e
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
        // 防打扰闸门的到期循环：补发尾部刷新与推迟到期的提示，随运行时一起停。
        if let Some(due) = context.notify_due {
            runtime = runtime.add_task(Box::new(
                flare_im_server_runtime::lifecycle::SpawnTask::with_shutdown(
                    "push-server-notify-due",
                    move |shutdown| async move {
                        due.run(shutdown).await;
                        flare_im_server_runtime::lifecycle::TaskResult::Ok(())
                    },
                ),
            ));
        }

        runtime
            .run()
            .await
            .map_err(flare_im_server_runtime::error::FlareError::from)
    }
}

const PROVENANCE_PATH: &str = "services.push_server.event_provenance_mode";

/// Refuse to consume until the deployment states how forged broker records are
/// excluded; see `flare_im_core_service_kit::push_delivery`. Runs before any consumer
/// or DLQ publisher exists, so a refused start leaves the broker backlog intact.
fn require_delivery_provenance(
    config: &PushServerConfig,
) -> Result<flare_im_core_service_kit::push_delivery::PushDeliveryMode> {
    flare_im_core_service_kit::push_delivery::require_push_delivery(
        "Push Server",
        PROVENANCE_PATH,
        config.event_provenance_mode.as_deref(),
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
        let error = ApplicationBootstrap::run(PushServerConfig::for_tests())
            .await
            .unwrap_err();
        assert_eq!(error.code(), Some(ErrorCode::ServiceUnavailable));
        assert!(error.to_string().contains("Push Server is paused"));
    }
}
