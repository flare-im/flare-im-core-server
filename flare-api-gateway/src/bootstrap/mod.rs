pub mod config;

use axum::extract::DefaultBodyLimit;
use flare_im_core_service_kit::{
    ImServiceRuntimePlan,
    app_runtime::{AppAccessPolicy, AppRuntimeCache},
    clients::{DownstreamGrpcResolver, GrpcClients},
    discovery::RegistryView,
    gateway::{GatewayScope, GatewaySettings},
    gateway_auth::AppRuntimeGuard,
    service_names::{API_GATEWAY, CAPABILITY, CONVERSATION, MESSAGE_INGEST, PUSH_PROXY},
};
use flare_im_server_runtime::error::{AnyhowContext, FlareError, Result};
use flare_im_server_runtime::{
    TokenService, TokenValidator,
    auth::{
        AuthProviderMode, RedisTokenStore, SignedContextSigner, TokenIssuer,
        build_http_hook_token_validator, build_token_issuer, build_token_validator,
    },
};
use flare_im_server_runtime_config::Registry;
use flare_im_server_runtime_lifecycle::ServiceRuntime;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tower::ServiceBuilder;
use tower_http::trace::TraceLayer;
use tracing::{info, warn};

use self::config::{ApiGatewayConfig, ApiGatewaySection};
use crate::interface::http::MessageContextSigner;
use crate::interface::http::capability_handler::CapabilityUserClient;
use crate::interface::http::platform::PlatformConfig;
use crate::interface::http::{PushTokenClient, with_request_rate_limit};
use crate::interface::http::{create_public_router, public_cors_layer};

/// 停机开始后 `/readyz` 回 503、但仍接请求的时长。
const READINESS_DRAIN_GRACE: Duration = Duration::from_secs(2);
/// 运行时停机时限：原先的 5s（在途请求收尾）加上就绪排空的时长。
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(7);

/// 进程入口：读配置（`config/services/flare-api-gateway.toml` 的 `services.api_gateway`）、初始化日志并启动网关。
pub async fn run() -> Result<()> {
    let startup = flare_im_core_service_kit::config::start(ApiGatewayConfig::load);
    let _tracing = startup.tracing;
    serve(&startup.tree, startup.config).await
}

async fn serve(
    tree: &flare_im_server_runtime_config::ConfigTree,
    config: ApiGatewayConfig,
) -> Result<()> {
    let service = &config.service;
    let registry = Arc::new(config.runtime.registry.clone());
    let plan = ImServiceRuntimePlan::for_service::<ApiGatewaySection>(
        tree,
        service.listen,
        service.metrics.as_ref(),
    )
    .with_health_targets(service.health_targets.clone());
    info!(address = %plan.address, "HTTP listen address resolved");

    let settings = GatewaySettings::new(
        GatewayScope::Api,
        plan.address,
        service.max_body_size,
        service.grpc.downstream(GatewayScope::Api, &*registry),
        config.auth.clone(),
        service.rate_limit.clone(),
    );

    let consul = flare_im_core_service_kit::discovery::ConsulAgent::new();
    let channels =
        Arc::new(flare_im_core_service_kit::discovery::GrpcChannelResolver::new(consul.clone(), &*registry));
    let (clients, push_tokens) =
        connect_downstream(&registry, Arc::clone(&channels), &settings).await?;

    // Hook-owned identity must not require or construct an unused local HMAC authority.
    let token_service = if settings.auth.mode == AuthProviderMode::CoreJwt {
        Some(build_token_service(&config))
    } else {
        None
    };
    let auth_validator = build_auth_validator(&settings, &config, &token_service)?;
    let app_guard = build_app_guard(&config).await?;
    let token_issuer = build_gateway_token_issuer(&settings, &token_service)?;
    let message_signer = load_message_signer(service)?;
    let platform_router = build_platform_router(&config, &registry).await?;

    // 用量预聚合（`api.calls`）：记录器以 Extension 交给鉴权中间件，flush 循环挂进运行时。
    let usage = flare_im_core_usage::UsageReporter::from_config(
        "flare-api-gateway",
        config.usage_url.as_deref(),
        service.usage_window_secs,
    )
    .await?;

    let capability_user_client =
        connect_capability_dispatch(service, &registry, &settings, channels).await?;
    // 限流在指标层之内：被拒的请求也计入 HTTP 指标。
    let app = with_request_rate_limit(create_public_router(clients), &settings.rate_limit)
        .layer(axum::Extension(capability_user_client))
        .layer(flare_im_core_service_kit::metrics::HttpMetricsLayer::new(
            API_GATEWAY,
        ))
        // services.api_gateway.max_body_size，缺省 16 MiB。
        .layer(DefaultBodyLimit::max(settings.server.max_body_size))
        .layer(axum::Extension(settings.clone()))
        .layer(axum::Extension(app_guard))
        .layer(axum::Extension(auth_validator))
        .layer(axum::Extension(token_issuer))
        .layer(axum::Extension(token_service))
        .layer(axum::Extension(MessageContextSigner(message_signer)))
        .layer(axum::Extension(push_tokens))
        .layer(axum::Extension(usage.recorder()))
        .layer(
            ServiceBuilder::new()
                .layer(TraceLayer::new_for_http())
                .layer(public_cors_layer()),
        );

    // Merge only after all client layers: Platform never accepts client JWT/app policy.
    let app = match platform_router {
        Some(platform) => app.merge(platform),
        None => app,
    };
    let runtime = build_runtime(&plan, app, usage);

    Ok(runtime
        .run_with_registration(|addr| {
            Box::pin(async move {
                flare_im_core_service_kit::discovery::register_runtime_service(
                    &consul,
                    &*registry,
                    &plan.service_name,
                    addr,
                    None,
                )
                .await
            })
        })
        .await?)
}

/// 连下游 gRPC 客户端与设备推送令牌用的 Push Proxy 客户端。
async fn connect_downstream(
    registry: &Arc<Registry>,
    channels: Arc<flare_im_core_service_kit::discovery::GrpcChannelResolver>,
    settings: &GatewaySettings,
) -> Result<(Arc<GrpcClients>, PushTokenClient)> {
    info!("Connecting to gRPC services...");
    // 每次下游调用（含排队等客户端锁）都按 grpc.request_timeout_secs 限时，超时回可重试的 503/504。
    let request_timeout = Duration::from_secs(settings.grpc.request_timeout_secs);
    let clients = Arc::new(
        GrpcClients::new(registry.clone(), &settings.grpc, Arc::clone(&channels))
            .await?
            .with_request_timeout(request_timeout),
    );
    info!(
        request_timeout_secs = settings.grpc.request_timeout_secs,
        "gRPC clients initialized"
    );

    // 设备推送令牌接口直连 Push Proxy 在地址簿里的地址（惰性连接，不阻塞启动）。
    let push_proxy_url = registry.static_endpoint(PUSH_PROXY)?;
    let push_tokens = PushTokenClient::connect_lazy(&push_proxy_url, request_timeout, channels)
        .map_err(FlareError::system)?;
    info!(push_proxy_url = %push_proxy_url, "device push token endpoint uses static Push Proxy address");
    Ok((clients, push_tokens))
}

/// 本地 HMAC 签发服务：签名密钥（services.api_gateway.token_secret，缺省读
/// FLARE_CORE_API_GATEWAY_TOKEN_SECRET，弱值在加载时拒绝）、有效期，以及可选的撤销/轮换存储。
fn build_token_service(config: &ApiGatewayConfig) -> Arc<TokenService> {
    let service = &config.service;
    let base = TokenService::new(
        service.token_secret.expose().to_string(),
        service.token_issuer.clone(),
        service.token_ttl_seconds,
    )
    .with_refresh_ttl(service.refresh_token_ttl_seconds);
    Arc::new(attach_token_store(base, config))
}

/// 接上 token 撤销/轮换存储：刷新令牌轮换后旧的立即作废、校验查撤销位。
/// 没配 `token_store` 则无状态（撤销为空操作）。
fn attach_token_store(base: TokenService, config: &ApiGatewayConfig) -> TokenService {
    let Some(url) = config.token_store_url.as_deref() else {
        info!("no token_store configured; token revoke/rotation disabled (stateless)");
        return base;
    };
    match RedisTokenStore::with_namespace(url, config.service.token_store_namespace.clone()) {
        Ok(store) => {
            info!("token store attached: refresh-token rotation-revoke enabled");
            base.with_store(Arc::new(store))
        }
        Err(err) => {
            warn!(%err, "failed to build token store; token revoke/rotation disabled (stateless)");
            base
        }
    }
}

fn build_auth_validator(
    settings: &GatewaySettings,
    config: &ApiGatewayConfig,
    token_service: &Option<Arc<TokenService>>,
) -> Result<Arc<dyn TokenValidator>> {
    let auth_validator = match token_service.as_ref() {
        Some(service) => build_token_validator(
            &settings.auth,
            service.clone(),
            &config.trusted_token_issuers,
        ),
        None => build_http_hook_token_validator(&settings.auth),
    }
    .context("failed to initialize gateway auth validator")?;
    let auth_validator = flare_im_core_service_kit::application_tokens::with_application_keys(
        auth_validator,
        &config.service.application_tokens,
    )?;
    info!(auth_mode = ?settings.auth.mode, "Gateway auth validator initialized");
    Ok(auth_validator)
}

/// 应用准入：策略与应用运行时投影库（strict 必须有投影库，加载时已核对）。
async fn build_app_guard(config: &ApiGatewayConfig) -> Result<AppRuntimeGuard> {
    let app_policy: AppAccessPolicy = config.service.app_policy;
    let app_runtime = match &config.app_runtime {
        Some((url, max_connections)) => AppRuntimeCache::connect(url, *max_connections)
            .await
            .map_err(FlareError::system)?,
        None => AppRuntimeCache::disabled(),
    };
    info!(
        policy = app_policy.as_str(),
        enabled = app_runtime.is_enabled(),
        "API app admission initialized"
    );
    Ok(AppRuntimeGuard::new(app_runtime, app_policy))
}

fn build_gateway_token_issuer(
    settings: &GatewaySettings,
    token_service: &Option<Arc<TokenService>>,
) -> Result<crate::interface::http::auth_handler::TokenIssuerHandle> {
    let token_issuer = crate::interface::http::auth_handler::TokenIssuerHandle(
        match token_service.as_ref() {
            Some(service) => build_token_issuer(&settings.auth, service.clone()),
            None if settings
                .auth
                .hook_issue_url
                .as_deref()
                .is_some_and(|url| !url.trim().is_empty()) =>
            {
                flare_im_server_runtime::auth::issuer::HttpHookTokenIssuer::new(&settings.auth)
                    .map(|issuer| Some(Arc::new(issuer) as Arc<dyn TokenIssuer>))
            }
            None => Ok(None),
        }
        .context("failed to initialize gateway token issuer")?,
    );
    if settings.auth.dev_issue {
        tracing::warn!(
            "AUTH_DEV_ISSUE is enabled: POST /api/v1/auth/tokens issues a token for ANY userId \
             without credentials. Local/dev only — anyone reaching this gateway can impersonate any user."
        );
    }
    info!(
        app_credentials = settings.auth.app_credentials.len(),
        dev_issue = settings.auth.dev_issue,
        issuer_ready = token_issuer.0.is_some(),
        "Gateway token issuer initialized"
    );
    Ok(token_issuer)
}

fn load_message_signer(service: &ApiGatewaySection) -> Result<SignedContextSigner> {
    SignedContextSigner::from_private_key(service.ctx_private_key.expose())
        .map_err(|e| FlareError::system(format!("invalid internal context private key: {e}")))
}

/// API Key 分区：只在 `services.api_gateway.platform` 存在时开启；直连地址簿里的 Conversation 与
/// Message Ingest，读本地主库（投影库）。
async fn build_platform_router(
    config: &ApiGatewayConfig,
    registry: &Registry,
) -> Result<Option<axum::Router>> {
    let Some(settings) = &config.service.platform else {
        return Ok(None);
    };
    let platform = PlatformConfig::from_settings(settings)
        .map_err(|_| FlareError::system("invalid Platform configuration"))?;
    let (primary_url, _) = config
        .app_runtime
        .as_ref()
        .ok_or_else(|| FlareError::system("Platform requires a local primary database"))?;
    let router = platform
        .router(
            primary_url,
            &registry.static_endpoint(CONVERSATION)?,
            &registry.static_endpoint(MESSAGE_INGEST)?,
        )
        .await
        .map_err(|_| FlareError::system("Platform initialization failed"))?;
    Ok(Some(router))
}

/// 浏览器 / 原生 SDK 的能力分发：开关打开时按发现（静态模式取地址簿）连 Capability。
async fn connect_capability_dispatch(
    service: &ApiGatewaySection,
    registry: &Arc<Registry>,
    settings: &GatewaySettings,
    channels: Arc<flare_im_core_service_kit::discovery::GrpcChannelResolver>,
) -> Result<CapabilityUserClient> {
    if !service.capability_dispatch {
        return Ok(CapabilityUserClient(None));
    }
    let capability = flare_im_core_service_kit::gateway::capability_downstream(&**registry);
    let resolver = DownstreamGrpcResolver::new(registry.clone(), settings.grpc.clone(), channels);
    let channel = resolver
        .connect_route(
            "capability",
            CAPABILITY,
            &capability.service_url,
            &capability.static_fallback,
        )
        .await?;
    Ok(CapabilityUserClient(Some(channel)))
}

/// 运行时：HTTP 监听（带就绪探针与停机排空）、用量 flush 循环、健康检查与指标端点。
fn build_runtime(
    plan: &ImServiceRuntimePlan,
    app: axum::Router,
    usage: flare_im_core_usage::UsageReporter,
) -> ServiceRuntime {
    // 就绪探针：上面的下游客户端、令牌与应用投影都已装配好，监听建立后即就绪；
    // `health_targets` 声明的依赖不可达时不就绪。
    let readiness = Arc::new(flare_im_core_service_kit::health::Readiness::new(
        flare_im_core_service_kit::health::dependency_checks(&plan.health_targets),
    ));
    let app = crate::interface::http::with_readiness_probe(app, readiness.clone());
    let address = plan.address;

    let runtime = flare_im_core_service_kit::health::attach_runtime_health_checks(
        ServiceRuntime::new(&plan.service_name)
            .with_address(address)
            .with_config(
                flare_im_server_runtime_lifecycle::RuntimeConfig::default()
                    .with_shutdown_timeout(SHUTDOWN_TIMEOUT),
            )
            .with_health_failure_action(
                flare_im_server_runtime_lifecycle::HealthFailureAction::GracefulShutdown,
            )
            .add_spawn_with_shutdown("gateway-http", move |shutdown_rx| async move {
                let listener = TcpListener::bind(address).await?;
                info!(address = %address, "✅ Gateway HTTP service is listening");
                readiness.mark_ready();

                axum::serve(
                    listener,
                    app.into_make_service_with_connect_info::<SocketAddr>(),
                )
                .with_graceful_shutdown(async move {
                    let _ = shutdown_rx.await;
                    // 先转 503 并继续接一会儿请求，让负载均衡的探测看到「不就绪」后摘流量，
                    // 再停止接受新连接。
                    readiness.mark_draining();
                    tokio::time::sleep(READINESS_DRAIN_GRACE).await;
                })
                .await
                .map_err(|e| e.into())
            })
            .add_spawn_with_shutdown("api-gateway-usage", move |shutdown_rx| {
                usage.run(shutdown_rx)
            }),
        &plan.health_targets,
    );
    flare_im_core_service_kit::metrics::attach_metrics_endpoint(
        runtime,
        &plan.service_name,
        plan.metrics.clone(),
    )
}
