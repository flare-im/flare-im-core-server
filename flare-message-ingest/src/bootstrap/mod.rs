//! 应用启动器 - 负责依赖注入和服务启动

use std::sync::Arc;
use std::time::Duration;

use flare_im_core_contracts::service_names::MESSAGE_INGEST;
use flare_im_server_runtime::error::{AnyhowContext, Result};
use flare_im_server_runtime_lifecycle::ServiceRuntime;
use tracing::info;

use crate::application::handlers::command::WalReplayHandler;

pub mod config;
pub mod wire;

/// Worker stack size. An unoptimized build keeps every awaited stage future of the send path on
/// the worker stack: SendSystemMessage needs a little over tokio's default 2 MiB there.
const WORKER_STACK_BYTES: usize = 8 * 1024 * 1024;

/// 进程入口：建运行时、初始化日志后启动服务。
pub fn run() -> Result<()> {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_stack_size(WORKER_STACK_BYTES)
        .build()
        .map_err(|e| {
            flare_im_server_runtime::error::FlareError::system(format!(
                "message ingest runtime: {e}"
            ))
        })?
        .block_on(async {
            let _tracing = flare_im_core_service_kit::tracing::init_tracing_from_config(None)?;
            ApplicationBootstrap::run().await?;
            Ok(())
        })
}

/// 应用启动器
pub struct ApplicationBootstrap;

impl ApplicationBootstrap {
    /// 运行应用的主入口点
    pub async fn run() -> Result<()> {
        let app_config = flare_im_core_service_kit::load_app_config_from_env();
        let service_config = app_config.message_ingest_service();
        let runtime_plan = flare_im_core_service_kit::build_service_runtime_plan(
            app_config,
            &service_config.runtime,
            MESSAGE_INGEST,
            "MESSAGE_INGEST",
            50182,
        )?;

        let consul = flare_im_core_service_kit::discovery::ConsulAgent::new();

        let context = wire::initialize(app_config, &consul)
            .await
            .context("wire::initialize failed")?;

        info!(address = %runtime_plan.address, "Message ingest bootstrap created successfully");

        Self::run_with_context(consul, context, runtime_plan).await
    }

    async fn run_with_context(
        consul: flare_im_core_service_kit::discovery::ConsulAgent,
        context: wire::ApplicationContext,
        runtime_plan: flare_im_core_service_kit::ImServiceRuntimePlan,
    ) -> Result<()> {
        let address = runtime_plan.address;
        let service_name = runtime_plan.service_name.clone();
        let grpc_metrics =
            flare_im_core_service_kit::metrics::GrpcMetricsLayer::new(service_name.clone());
        let send_grpc = context.message_send_grpc.clone();
        let config = context.config.clone();
        let wal_replay_handler = context.wal_replay_handler.clone();
        let usage = context.usage;
        let hook_tasks = context.hook_tasks;
        let wal_replay_enabled = config.wal_replay_enabled;
        let wal_replay_interval_ms = config.wal_replay_interval_ms.max(100);
        let wal_replay_error_backoff_ms = config.wal_replay_error_backoff_ms.max(100);
        let wal_replay_batch_limit = config.wal_replay_batch_limit;
        let wal_replay_claim_lease_ms = config.wal_replay_claim_lease_ms.max(1000);

        info!(
            address = %address,
            port = %address.port(),
            "Starting Message Ingest gRPC service"
        );

        let mut service_runtime = add_grpc_server(
            runtime_plan.service_runtime(),
            address,
            grpc_metrics,
            send_grpc,
        );

        service_runtime = service_runtime
            .add_spawn_with_shutdown("message-ingest-usage", move |shutdown_rx| {
                usage.run(shutdown_rx)
            });

        service_runtime = add_hook_tasks(service_runtime, hook_tasks);

        if context.config.metrics.enabled {
            let metrics_config = context.config.metrics.clone();
            service_runtime = service_runtime.add_spawn_with_shutdown(
                "message-ingest-metrics",
                move |shutdown_rx| async move {
                    flare_im_core_service_kit::metrics::serve_prometheus_metrics(
                        metrics_config,
                        shutdown_rx,
                    )
                    .await
                },
            );
        }

        if wal_replay_enabled && wal_replay_batch_limit > 0 {
            service_runtime = service_runtime.add_spawn_with_shutdown(
                "message-ingest-wal-replay",
                move |shutdown_rx| {
                    run_wal_replay_loop(
                        wal_replay_handler,
                        wal_replay_interval_ms,
                        wal_replay_error_backoff_ms,
                        wal_replay_batch_limit,
                        wal_replay_claim_lease_ms,
                        shutdown_rx,
                    )
                },
            );
        } else {
            tracing::info!(
                enabled = wal_replay_enabled,
                batch_limit = wal_replay_batch_limit,
                "Message ingest WAL replay loop disabled"
            );
        }

        let metadata = registration_metadata(&config);

        let metadata_clone = Some(metadata);

        service_runtime
            .run_with_registration(move |addr| {
                let metadata = metadata_clone.clone();
                let service_name = service_name.clone();
                Box::pin(async move {
                    flare_im_core_service_kit::discovery::register_runtime_service_only_with_metadata(
                        &consul,
                        &service_name,
                        addr,
                        None,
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

/// 发送与通知两个 gRPC 服务挂进运行时。
fn add_grpc_server(
    service_runtime: ServiceRuntime,
    address: std::net::SocketAddr,
    grpc_metrics: flare_im_core_service_kit::metrics::GrpcMetricsLayer,
    send_grpc: crate::interface::grpc::MessageSendGrpcHandler,
) -> ServiceRuntime {
    use flare_grpc_proto::message::message_send_service_server::MessageSendServiceServer;
    use flare_grpc_proto::message::notification_service_server::NotificationServiceServer;
    use tonic::transport::Server;

    let address_clone = address;
    service_runtime.add_spawn_with_shutdown("message-ingest-grpc", move |shutdown_rx| async move {
        use flare_im_server_runtime::middleware::ContextLayer;

        let notification_service = ContextLayer::new()
            .allow_missing()
            .layer(NotificationServiceServer::new(send_grpc.clone()));
        let send_service = ContextLayer::new()
            .allow_missing()
            .layer(MessageSendServiceServer::new(send_grpc));

        Server::builder()
            .layer(grpc_metrics)
            .add_service(send_service)
            .add_service(notification_service)
            .serve_with_shutdown(address_clone, async {
                let _ = shutdown_rx.await;
            })
            .await
            .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> {
                tracing::error!(
                    %address_clone,
                    error = %e,
                    "message ingest gRPC listen/serve failed"
                );
                Box::new(std::io::Error::new(
                    std::io::ErrorKind::AddrInUse,
                    format!("gRPC server error on {address_clone}: {e}"),
                ))
            })
    })
}

/// Hook 配置热加载与执行记录写入挂进运行时。
fn add_hook_tasks(
    mut service_runtime: ServiceRuntime,
    hook_tasks: wire::HookBackgroundTasks,
) -> ServiceRuntime {
    if let Some(reloader) = hook_tasks.reloader {
        service_runtime = service_runtime.add_spawn_with_shutdown(
            "message-ingest-hook-config",
            move |shutdown_rx| async move {
                reloader.run(shutdown_rx).await;
                Ok(())
            },
        );
    }
    // 执行记录：批量写库，停机时写完缓冲。
    if let Some(writer) = hook_tasks.writer {
        service_runtime = service_runtime.add_spawn_with_shutdown(
            "message-ingest-hook-execution-writer",
            move |shutdown_rx| async move {
                flare_im_core_hooks::hooks::execution::run_writer(
                    writer.buffer,
                    writer.sink,
                    writer.flush_interval,
                    shutdown_rx,
                )
                .await;
                Ok(())
            },
        );
    }
    service_runtime
}

async fn run_wal_replay_loop(
    wal_replay_handler: Arc<WalReplayHandler>,
    wal_replay_interval_ms: u64,
    wal_replay_error_backoff_ms: u64,
    wal_replay_batch_limit: usize,
    wal_replay_claim_lease_ms: u64,
    mut shutdown_rx: tokio::sync::oneshot::Receiver<()>,
) -> std::result::Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let mut ticker = tokio::time::interval(Duration::from_millis(wal_replay_interval_ms));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    tracing::info!(
        interval_ms = wal_replay_interval_ms,
        error_backoff_ms = wal_replay_error_backoff_ms,
        batch_limit = wal_replay_batch_limit,
        claim_lease_ms = wal_replay_claim_lease_ms,
        "Starting message ingest WAL replay loop"
    );

    loop {
        tokio::select! {
            _ = &mut shutdown_rx => {
                tracing::info!("Stopping message ingest WAL replay loop");
                break;
            }
            _ = ticker.tick() => {
                match wal_replay_handler.replay_once(wal_replay_batch_limit).await {
                    Ok(report) => {
                        // 只领到隔离条目（每个已记过一次 ERROR）的轮次不再每轮记 INFO。
                        if report.scanned > report.quarantined {
                            tracing::info!(
                                scanned = report.scanned,
                                replayed = report.replayed,
                                failed = report.failed,
                                skipped = report.skipped,
                                quarantined = report.quarantined,
                                "WAL replay cycle completed"
                            );
                        } else if report.quarantined > 0 {
                            tracing::debug!(
                                quarantined = report.quarantined,
                                "WAL replay cycle found only quarantined entries"
                            );
                        } else {
                            tracing::trace!("WAL replay cycle completed with no pending messages");
                        }
                    }
                    Err(error) => {
                        tracing::error!(
                            error = %error,
                            backoff_ms = wal_replay_error_backoff_ms,
                            "WAL replay cycle failed; backing off"
                        );

                        let backoff = tokio::time::sleep(Duration::from_millis(
                            wal_replay_error_backoff_ms,
                        ));
                        tokio::pin!(backoff);
                        tokio::select! {
                            _ = &mut shutdown_rx => {
                                tracing::info!("Stopping message ingest WAL replay loop");
                                break;
                            }
                            _ = &mut backoff => {}
                        }
                    }
                }
            }
        }
    }

    Ok(())
}

/// 服务注册元数据：server_id 与 svid。
fn registration_metadata(
    config: &config::MessageIngestConfig,
) -> std::collections::HashMap<String, String> {
    let mut metadata: std::collections::HashMap<String, String> = std::collections::HashMap::new();

    if let Some(server_id) = config.server_id.as_ref() {
        metadata.insert("server_id".to_string(), server_id.to_string());
    }

    let svid = config.svid.as_deref().unwrap_or("svid.im");
    metadata.insert("svid".to_string(), svid.to_string());
    metadata
}
