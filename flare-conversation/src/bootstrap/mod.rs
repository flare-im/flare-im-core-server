pub mod config;
use flare_im_core_contracts::service_names::CONVERSATION;
use flare_im_server_runtime::config::Registry;
use flare_im_server_runtime::error::AnyhowContext;
use flare_im_server_runtime::lifecycle::ServiceRuntime;
use tower::Layer;
use tracing::info;

use self::config::{ConversationConfig, ConversationSection};

mod wire;

pub use wire::{ApplicationContext, ProductionConversationAdapters};

/// 进程入口：加载配置（日志随之初始化）后启动服务。
pub async fn run() -> flare_im_server_runtime::error::Result<()> {
    let startup = flare_im_core_service_kit::config::start(ConversationConfig::load);
    ApplicationBootstrap::run(&startup.tree, startup.config).await
}

/// 应用启动器
pub struct ApplicationBootstrap;

impl ApplicationBootstrap {
    /// 运行应用的主入口点
    pub async fn run(
        tree: &flare_im_server_runtime::config::ConfigTree,
        config: ConversationConfig,
    ) -> flare_im_server_runtime::error::Result<()> {
        let runtime_plan = flare_im_core_service_kit::ImServiceRuntimePlan::for_service::<
            ConversationSection,
        >(tree, config.section.listen, config.section.metrics.as_ref());
        info!(address = %runtime_plan.address, "Server address parsed successfully");

        // 使用 Wire 风格的依赖注入构建应用上下文
        let consul = flare_im_core_service_kit::discovery::ConsulAgent::new();
        let context = self::wire::initialize(&config, &consul)
            .await
            .context("wire::initialize failed")?;

        info!("ApplicationBootstrap created successfully");

        // 读接口的身份边界：每次读都必须带验过签的 x-flare-ctx，身份以之为准；没有公钥不启动。
        // The key set, not the single Cell key: Platform API roster reads are signed with the API
        // gateway's own key (`kid=api-gateway`), see `interface::grpc::service_readers`.
        let read_keys = flare_im_server_runtime::auth::KeySet::from_sources(
            config
                .section
                .internal_ctx_public_keys
                .as_ref()
                .map(|k| k.expose()),
            config
                .section
                .internal_ctx_public_key
                .as_ref()
                .map(|k| k.expose()),
        )
        .map_err(|e| {
            flare_im_server_runtime::error::FlareError::system(format!(
                "{CONVERSATION} needs a valid Cell public key set: {e}"
            ))
        })?
        .ok_or_else(|| {
            flare_im_server_runtime::error::FlareError::system(format!(
                "{CONVERSATION} needs services.conversation.internal_ctx_public_key(s)"
            ))
        })?;
        let verifier = flare_im_server_runtime::SignedContextVerifier::from_key_set(read_keys);

        // 运行服务
        Self::run_with_context(consul, config.registry, context, runtime_plan, verifier).await
    }

    /// 运行服务（带应用上下文）
    async fn run_with_context(
        consul: flare_im_core_service_kit::discovery::ConsulAgent,
        registry: Registry,
        context: ApplicationContext,
        runtime_plan: flare_im_core_service_kit::ImServiceRuntimePlan,
        verifier: flare_im_server_runtime::SignedContextVerifier,
    ) -> flare_im_server_runtime::error::Result<()> {
        use flare_im_core_protocol_grpc::conversation::conversation_admin_service_server::ConversationAdminServiceServer;
        use flare_im_core_protocol_grpc::conversation::conversation_manage_service_server::ConversationManageServiceServer;
        use tonic::transport::Server;

        let address = runtime_plan.address;
        let service_name = runtime_plan.service_name.clone();
        let grpc_metrics =
            flare_im_core_service_kit::metrics::GrpcMetricsLayer::new(service_name.clone());
        let handler = context.handler.clone();
        let admin_handler = context.admin_handler.clone();
        let admin_context = context.admin_context;

        info!(
            address = %address,
            port = %address.port(),
            "Starting Conversation gRPC service..."
        );

        let address_clone = address;
        let runtime = runtime_plan.service_runtime().add_spawn_with_shutdown(
            "conversation-grpc",
            move |shutdown_rx| async move {
                use flare_im_core_protocol_grpc::conversation::{
                    conversation_service_account_service_server::ConversationServiceAccountServiceServer,
                    conversation_user_service_server::ConversationUserServiceServer,
                    message_read_receipt_service_server::MessageReadReceiptServiceServer,
                };
                use flare_im_core_service_kit::staff_context::management_rpc_layer;
                use flare_im_server_runtime::middleware::ContextLayer;

                let read_layer = flare_im_server_runtime::SignedIdentityLayer::new(verifier.clone());
                let read_svc =
                    crate::interface::grpc::signed_read_service(handler.clone(), &read_layer);
                let read_receipt_svc = management_rpc_layer(
                    "flare.conversation.v1.MessageReadReceiptService", verifier.clone(),
                )?.layer(MessageReadReceiptServiceServer::new(handler.clone()));
                let user = management_rpc_layer(
                    "flare.conversation.v1.ConversationUserService", verifier.clone(),
                )?.layer(ConversationUserServiceServer::new(handler.clone()));
                let accounts = management_rpc_layer(
                    "flare.conversation.v1.ConversationServiceAccountService", verifier,
                )?.layer(ConversationServiceAccountServiceServer::new(handler.clone()));
                // 服务身份按用户读：一律要求签名，只放行 Cell 内服务。
                let internal_read_svc = crate::interface::grpc::signed_internal_read_service(
                    handler.clone(),
                    &read_layer,
                );
                // 调用者本人的用户级通知设置：只放行用户身份。
                let notification_settings_svc =
                    crate::interface::grpc::signed_notification_settings_service(
                        handler.clone(),
                        &read_layer,
                    );
                // 会话管理仍按调用方元数据（PurgeConversationHistory 除外，逐 RPC 验签）：业务
                // 集成服务以服务签名代成员调用，「服务代用户」的表达定下之前不能套用读接口的冲突规则。
                let manage_svc = ContextLayer::new()
                    .allow_missing()
                    .layer(ConversationManageServiceServer::new(handler));
                let admin_svc = tower::Layer::layer(
                    &admin_context,
                    ConversationAdminServiceServer::new(admin_handler),
                );

                Server::builder()
                    .layer(grpc_metrics)
                    .add_service(read_svc)
                    .add_service(read_receipt_svc)
                    .add_service(user)
                    .add_service(accounts)
                    .add_service(internal_read_svc)
                    .add_service(notification_settings_svc)
                    .add_service(manage_svc)
                    .add_service(admin_svc)
                    .serve_with_shutdown(address_clone, async {
                        let _ = shutdown_rx.await;
                    })
                    .await
                    .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> {
                        Box::new(std::io::Error::other(format!("gRPC server error: {}", e)))
                    })
            },
        );

        let runtime = spawn_event_consumers(
            runtime,
            context.event_handler,
            context.read_receipt_feed,
            context.conversation_ensure_feed,
        );

        // 运行服务（带服务注册）
        runtime
            .run_with_registration(|addr| {
                Box::pin(async move {
                    flare_im_core_service_kit::discovery::register_runtime_service(
                        &consul,
                        &registry,
                        &service_name,
                        addr,
                        None,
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

/// 把已初始化的 JetStream 订阅接到会话事件处理上，纳入 Runtime 管理；停机信号到达即退出循环，
/// 不再等运行时的任务停机超时。
fn spawn_event_consumers(
    mut runtime: ServiceRuntime,
    handler: std::sync::Arc<wire::ProductionEventHandler>,
    read_receipt_feed: Option<crate::infrastructure::adapters::event_feed_mq::MqEventFeed>,
    conversation_ensure_feed: Option<crate::infrastructure::adapters::event_feed_mq::MqEventFeed>,
) -> ServiceRuntime {
    if let Some(feed) = read_receipt_feed {
        let handler = std::sync::Arc::clone(&handler);
        runtime =
            runtime.add_spawn_with_shutdown("read-receipt-consumer", |shutdown_rx| async move {
                feed.run_until(
                    async {
                        let _ = shutdown_rx.await;
                    },
                    |payload, transport_app| {
                        let handler = std::sync::Arc::clone(&handler);
                        async move {
                            handler
                                .handle_message_event(&payload, transport_app.as_deref())
                                .await
                        }
                    },
                )
                .await;
                Ok(())
            });
    }

    if let Some(feed) = conversation_ensure_feed {
        runtime = runtime.add_spawn_with_shutdown(
            "conversation-ensure-consumer",
            |shutdown_rx| async move {
                feed.run_until(
                    async {
                        let _ = shutdown_rx.await;
                    },
                    |payload, transport_app| {
                        let handler = std::sync::Arc::clone(&handler);
                        async move {
                            handler
                                .handle_conversation_ensure(&payload, transport_app.as_deref())
                                .await
                        }
                    },
                )
                .await;
                Ok(())
            },
        );
    }
    runtime
}
