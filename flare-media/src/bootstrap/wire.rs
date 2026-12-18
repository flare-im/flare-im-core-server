//! Wire 风格的依赖注入模块
//!
//! 类似 Go 的 Wire 框架，提供简单的依赖构建方法

use std::sync::Arc;

use flare_im_server_runtime::error::{AnyhowContext, Result};

use crate::application::handlers::command::media_service::MediaService;
use crate::application::handlers::{MediaCommandHandler, MediaQueryHandler};
use crate::bootstrap::config::MediaConfig;
use crate::domain::MediaDomainConfig;
use crate::domain::ports::{
    LocalStoreRef, MetadataCacheRef, ObjectRepositoryRef, UploadSessionStoreRef,
};
use crate::domain::write_repo::{MetadataStoreRef, ReferenceStoreRef};
use crate::infrastructure::adapters::local_store_filesystem::FilesystemMediaStore;
use crate::infrastructure::adapters::metadata_cache_redis::RedisMetadataCache;
use crate::infrastructure::adapters::object_store_s3::build_object_store;
use crate::infrastructure::adapters::upload_session_fallback::FallbackUploadSessionStore;
use crate::infrastructure::adapters::upload_session_memory::MemoryUploadSessionStore;
use crate::infrastructure::adapters::upload_session_redis::RedisUploadSessionStore;
use crate::infrastructure::postgres_write::PostgresMetadataStore;
use crate::interface::grpc::MediaGrpcHandler;
use tracing::warn;

/// 应用上下文 - 包含所有已初始化的服务
pub struct ApplicationContext {
    pub audit_delivery: Option<(
        Arc<sqlx::PgPool>,
        flare_im_core_service_kit::audit_effects::AuditEffects,
    )>,
    pub variant_worker: crate::infrastructure::adapters::image_variant::Worker,
    pub handler: MediaGrpcHandler,
    /// 供后台任务（过期上传会话回收）使用的领域服务。
    pub media_service: Arc<MediaService>,
    /// 用量预聚合（对象字节存量变化与出口）；启动层把它的 flush 循环挂进运行时。
    pub usage: flare_im_core_usage::UsageReporter,
}

/// 构建应用上下文
///
/// 类似 Go Wire 的 Initialize 函数，按照依赖顺序构建所有组件
///
/// # 参数
/// * `media_config` - 解析好的启动配置
///
/// # 返回
/// * `ApplicationContext` - 构建好的应用上下文
pub async fn initialize(
    media_config: &MediaConfig,
    consul: &flare_im_core_service_kit::discovery::ConsulAgent,
) -> Result<ApplicationContext> {
    let usage = flare_im_core_usage::UsageReporter::from_config(
        "flare-media",
        media_config.usage_nats_url.as_deref(),
        media_config.service.usage_window_secs,
    )
    .await?;
    let reader = crate::infrastructure::adapters::message_attachment_grpc::Reader::connect(
        Arc::new(
            // 进程级 gRPC 通道解析器。
            flare_im_core_service_kit::discovery::GrpcChannelResolver::new(
                consul.clone(),
                &media_config.registry,
            ),
        ),
        &media_config.registry,
    )
    .await?;
    let (renderer, variant_worker) = crate::infrastructure::adapters::image_variant::channel();
    let (media_service, audit_pool) =
        build_media_service(media_config, usage.recorder(), reader, renderer)
            .await
            .context("Failed to build media service")?;

    // 3. 构建命令处理器
    let command_handler = Arc::new(MediaCommandHandler::new(
        media_service.clone(),
        Arc::new(crate::infrastructure::adapters::media_processor_ffmpeg::MediaProcessor),
    ));

    // 4. 构建查询处理器
    let query_handler = Arc::new(MediaQueryHandler::new(media_service.clone()));

    // 5. 构建 gRPC 处理器
    let handler = MediaGrpcHandler::new(command_handler, query_handler);

    let audit_delivery = if let Some(pool) = audit_pool {
        let publisher = flare_im_core_service_kit::audit_effects::AuditEffects::from_url(
            "flare-media",
            media_config.audit_nats_url.as_deref(),
        )
        .await?;
        if publisher.enabled() {
            Some((pool, publisher))
        } else {
            tracing::warn!(
                "Media source evidence is retained in PostgreSQL; broker delivery is disabled"
            );
            None
        }
    } else {
        None
    };
    Ok(ApplicationContext {
        variant_worker,
        audit_delivery,
        handler,
        media_service,
        usage,
    })
}

/// 构建媒体服务
async fn build_media_service(
    config: &MediaConfig,
    usage: flare_im_core_usage::UsageRecorder,
    reader: Arc<dyn crate::domain::ports::MessageAttachmentReader>,
    renderer: Arc<dyn crate::domain::ports::Renderer>,
) -> Result<(Arc<MediaService>, Option<Arc<sqlx::PgPool>>)> {
    let object_repo: Option<ObjectRepositoryRef> = build_object_store(
        config
            .object_storage
            .as_ref()
            .map(|storage| (storage, &config.service.object_store)),
    )
    .await?;

    let (metadata_store, reference_store, audit_pool): (
        Option<MetadataStoreRef>,
        Option<ReferenceStoreRef>,
        Option<Arc<sqlx::PgPool>>,
    ) = match config.postgres.as_ref() {
        Some(postgres) => {
            let store = PostgresMetadataStore::from_config(postgres).await?;
            let metadata_store: MetadataStoreRef = Arc::new(store.clone());
            let reference_store: ReferenceStoreRef = Arc::new(store.clone());
            (
                Some(metadata_store),
                Some(reference_store),
                Some(store.audit_pool()),
            )
        }
        None => (None, None, None),
    };

    let metadata_cache: Option<MetadataCacheRef> = match config.redis_url.as_deref() {
        Some(url) => Some(Arc::new(
            RedisMetadataCache::new(url, &config.service.redis_namespace).await?,
        ) as MetadataCacheRef),
        None => None,
    };

    let memory_fallback_store: UploadSessionStoreRef =
        Arc::new(MemoryUploadSessionStore::new()) as UploadSessionStoreRef;
    let upload_conversation_store: Option<UploadSessionStoreRef> = match config
        .upload_session_redis_url
        .as_deref()
    {
        Some(url) => {
            match RedisUploadSessionStore::new(
                url,
                &config.upload_session_namespace,
                config.service.chunk_ttl_seconds,
            )
            .await
            {
                Ok(store) => {
                    warn!("multipart upload session store mode: redis(primary)+memory(fallback)");
                    let primary: UploadSessionStoreRef = Arc::new(store) as UploadSessionStoreRef;
                    Some(Arc::new(FallbackUploadSessionStore::new(
                        primary,
                        memory_fallback_store,
                    )) as UploadSessionStoreRef)
                }
                Err(err) => {
                    warn!(
                        error = %err,
                        "failed to initialize redis upload session store, fallback to in-memory store"
                    );
                    Some(memory_fallback_store)
                }
            }
        }
        None => {
            warn!(
                "upload_session_redis_url is not configured, fallback to in-memory multipart session store"
            );
            Some(memory_fallback_store)
        }
    };

    let local_store: Option<LocalStoreRef> = match config.service.local_storage_dir.as_deref() {
        Some(dir) => Some(Arc::new(FilesystemMediaStore::new(
            dir,
            config.service.local_base_url.clone(),
        )?)),
        None => None,
    };

    // 构建领域配置值对象
    let mut domain_config = MediaDomainConfig::new(
        config.service.redis_ttl_seconds,
        config.cdn_base_url.clone(),
        config.service.orphan_grace_seconds,
        std::path::PathBuf::from(&config.service.chunk_upload_dir),
        config.service.chunk_ttl_seconds,
        config.service.max_chunk_size_bytes,
    );
    // 范围已在加载时检查（MediaSection::validate）。
    domain_config.admin_image_upload = config.admin_image_upload.clone();
    domain_config.application_media_validators =
        config.service.application_media_validators.clone();
    domain_config.user_image_resolvers = config.service.user_image_resolvers.clone();

    Ok((
        Arc::new(
            MediaService::new(
                object_repo,
                metadata_store,
                reference_store,
                metadata_cache,
                upload_conversation_store,
                local_store,
                domain_config,
            )
            .with_usage(usage)
            .with_renderer(renderer)
            .with_message_reader(reader),
        ),
        audit_pool,
    ))
}
