//! 服务注册发现初始化：按 `registry` 段（[`RegistryView`]）注册与发现；静态模式下不注册、不发现。
//! 底层注册/发现类型来自 `flare_im_server_runtime::discovery`。

use std::net::SocketAddr;
use uuid::Uuid;

use super::{
    BackendType, ConsulAgent, DiscoveryFactory, ServiceDiscover, ServiceDiscoverUpdater,
    ServiceInstance, ServiceRegistry, TagFilter,
};
use crate::RegistryConfig;
use crate::discovery::RegistryView;

/// 将注册中心类型字符串转换为 BackendType
///
/// 这是一个内部辅助函数，用于统一处理 backend type 的转换逻辑
fn parse_backend_type(registry_type: &str) -> Result<BackendType, String> {
    match registry_type.to_lowercase().as_str() {
        "etcd" => Ok(BackendType::Etcd),
        "consul" => Ok(BackendType::Consul),
        "dns" => Ok(BackendType::Dns),
        "mesh" => Ok(BackendType::Mesh),
        _ => Err(format!("Unsupported registry type: {}", registry_type)),
    }
}

/// 生成实例 ID（如果未提供）
///
/// 生成格式: `{service_type}-{uuid_short}`
/// 例如: `session-a1b2c3d4`
fn generate_instance_id(service_type: &str, instance_id: Option<String>) -> String {
    instance_id.unwrap_or_else(|| format!("{}-{}", service_type, &Uuid::new_v4().to_string()[..8]))
}

/// 从应用配置自动初始化服务注册发现（服务注册 + 发现）
///
/// 如果配置中启用了 registry，会自动创建服务注册和发现实例
/// 如果未配置 registry，返回 None
///
/// # 参数
/// * `app_config` - 应用配置
/// * `service_type` - 服务类型（如 "session", "signaling-online"）
/// * `service_address` - 服务地址（SocketAddr）
/// * `instance_id` - 可选的实例 ID（如果不提供，会自动生成）
///
/// # 返回
/// 返回 `(ServiceRegistry, ServiceDiscover, ServiceDiscoverUpdater)` 元组（如果配置了 registry），否则返回 None
pub async fn init_from_config(
    consul: &ConsulAgent,
    app_config: &impl RegistryView,
    service_type: &str,
    service_address: SocketAddr,
    instance_id: Option<String>,
) -> Result<
    Option<(ServiceRegistry, ServiceDiscover, ServiceDiscoverUpdater)>,
    Box<dyn std::error::Error + Send + Sync>,
> {
    // 检查是否配置了注册中心
    if let Some(registry_config) = &app_config.registry_config() {
        // 如果配置了注册中心，则初始化服务注册发现
        init_from_registry_config(
            consul,
            registry_config,
            service_type,
            service_address,
            instance_id,
        )
        .await
        .map(Some)
    } else {
        // 如果未配置注册中心，则返回 None
        Ok(None)
    }
}

/// 从注册中心配置初始化服务注册发现
///
/// # 参数
/// * `registry_config` - 注册中心配置
/// * `service_type` - 服务类型
/// * `service_address` - 服务地址
/// * `instance_id` - 可选的实例 ID（如果不提供，会自动生成）
///
/// # 返回
/// 返回 `(ServiceRegistry, ServiceDiscover, ServiceDiscoverUpdater)` 元组
pub async fn init_from_registry_config(
    consul: &ConsulAgent,
    registry_config: &RegistryConfig,
    service_type: &str,
    service_address: SocketAddr,
    instance_id: Option<String>,
) -> Result<
    (ServiceRegistry, ServiceDiscover, ServiceDiscoverUpdater),
    Box<dyn std::error::Error + Send + Sync>,
> {
    // 解析注册中心类型
    let backend_type = parse_backend_type(&registry_config.registry_type)
        .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { Box::from(e) })?;

    // 生成实例 ID
    let instance_id = generate_instance_id(service_type, instance_id);

    // 创建服务实例
    let mut instance = ServiceInstance::new(service_type, instance_id, service_address);

    // 设置命名空间（如果配置了）
    if !registry_config.namespace.is_empty() {
        instance = instance.with_namespace(&registry_config.namespace);
    }

    // 使用 DiscoveryFactory::register_and_discover 创建服务注册和发现
    let (registry, discover, updater) = DiscoveryFactory::register_and_discover_with_consul(
        consul,
        crate::config::CORE_ENV,
        backend_type,
        registry_config.endpoints.clone(),
        service_type.to_string(),
        instance,
    )
    .await
    .map_err(|e| format!("Failed to register and discover service: {}", e))?;

    tracing::info!(
        service_type = %service_type,
        registry_type = %registry_config.registry_type,
        "✅ Service registered and discovery initialized"
    );

    Ok((registry, discover, updater))
}

/// 注册服务（支持元数据）
///
/// # 参数
/// * `service_type` - 服务类型
/// * `service_address` - 服务地址
/// * `instance_id` - 可选的实例 ID
/// * `metadata` - 可选的元数据 HashMap（用于服务发现时的过滤）
///
/// # 返回
/// 返回 `ServiceRegistry`（如果配置了 registry），否则返回 None
/// 按 `registry` 段注册本服务；静态模式不注册（返回 `None`）。
pub async fn register_runtime_service(
    consul: &ConsulAgent,
    registry: &impl RegistryView,
    service_type: &str,
    service_address: SocketAddr,
    metadata: Option<std::collections::HashMap<String, String>>,
) -> Result<
    Option<Box<dyn flare_im_server_runtime_lifecycle::registry::ServiceRegistry>>,
    Box<dyn std::error::Error + Send + Sync>,
> {
    let registry = register_service_from_config_with_metadata(
        consul,
        registry,
        service_type,
        service_address,
        None,
        metadata,
    )
    .await?;
    Ok(crate::discovery::adapt_registry(registry))
}

/// 从应用配置只注册服务（不进行服务发现）
///
/// # 参数
/// * `app_config` - 应用配置
/// * `service_type` - 服务类型
/// * `service_address` - 服务地址
/// * `instance_id` - 可选的实例 ID（如果不提供，会自动生成）
///
/// # 返回
/// 返回 `ServiceRegistry`（如果配置了 registry），否则返回 None
pub async fn register_service_from_config(
    consul: &ConsulAgent,
    app_config: &impl RegistryView,
    service_type: &str,
    service_address: SocketAddr,
    instance_id: Option<String>,
) -> Result<Option<ServiceRegistry>, Box<dyn std::error::Error + Send + Sync>> {
    register_service_from_config_with_metadata(
        consul,
        app_config,
        service_type,
        service_address,
        instance_id,
        None,
    )
    .await
}

/// 从应用配置只注册服务（不进行服务发现，支持元数据）
///
/// # 参数
/// * `app_config` - 应用配置
/// * `service_type` - 服务类型
/// * `service_address` - 服务地址
/// * `instance_id` - 可选的实例 ID（如果不提供，会自动生成）
/// * `metadata` - 可选的元数据 HashMap（用于服务发现时的过滤）
///
/// # 返回
/// 返回 `ServiceRegistry`（如果配置了 registry），否则返回 None
pub async fn register_service_from_config_with_metadata(
    consul: &ConsulAgent,
    app_config: &impl RegistryView,
    service_type: &str,
    service_address: SocketAddr,
    instance_id: Option<String>,
    metadata: Option<std::collections::HashMap<String, String>>,
) -> Result<Option<ServiceRegistry>, Box<dyn std::error::Error + Send + Sync>> {
    // 如果配置了 registry，只注册服务
    if let Some(registry_config) = &app_config.registry_config() {
        register_service_from_registry_config_with_metadata(
            consul,
            registry_config,
            service_type,
            service_address,
            instance_id,
            metadata,
        )
        .await
        .map(Some)
    } else {
        Ok(None)
    }
}

/// 从注册中心配置只注册服务（不进行服务发现）
///
/// # 参数
/// * `registry_config` - 注册中心配置
/// * `service_type` - 服务类型
/// * `service_address` - 服务地址
/// * `instance_id` - 可选的实例 ID（如果不提供，会自动生成）
///
/// # 返回
/// 返回 `ServiceRegistry`
pub async fn register_service_from_registry_config(
    consul: &ConsulAgent,
    registry_config: &RegistryConfig,
    service_type: &str,
    service_address: SocketAddr,
    instance_id: Option<String>,
) -> Result<ServiceRegistry, Box<dyn std::error::Error + Send + Sync>> {
    register_service_from_registry_config_with_metadata(
        consul,
        registry_config,
        service_type,
        service_address,
        instance_id,
        None,
    )
    .await
}

/// 从注册中心配置只注册服务（不进行服务发现，支持元数据）
///
/// # 参数
/// * `registry_config` - 注册中心配置
/// * `service_type` - 服务类型
/// * `service_address` - 服务地址
/// * `instance_id` - 可选的实例 ID（如果不提供，会自动生成）
/// * `metadata` - 可选的元数据 HashMap（key-value 对，会添加到 tags 和 metadata.custom 中）
///   常用的 key 包括：
///   - `svid`: 业务系统标识符（如 "svid.im"），用于服务发现过滤
///   - `server_id`: 服务器 ID，用于标识服务实例
///   - `shard_id`: 分片 ID（如果使用分片）
///   - `region`: 区域标识
///   - `az`: 可用区标识
///
/// # 返回
/// 返回 `ServiceRegistry`
pub async fn register_service_from_registry_config_with_metadata(
    consul: &ConsulAgent,
    registry_config: &RegistryConfig,
    service_type: &str,
    service_address: SocketAddr,
    instance_id: Option<String>,
    metadata: Option<std::collections::HashMap<String, String>>,
) -> Result<ServiceRegistry, Box<dyn std::error::Error + Send + Sync>> {
    let backend_type = parse_backend_type(&registry_config.registry_type)
        .map_err(|e| -> Box<dyn std::error::Error + Send + Sync> { Box::from(e) })?;

    let config = registration_discovery_config(registry_config, service_type, backend_type)?;

    // 创建后端
    let backend = DiscoveryFactory::create_backend_with_consul(consul, &config).await?;

    // 创建服务实例
    let instance_id = generate_instance_id(service_type, instance_id);

    let mut instance = ServiceInstance::new(service_type, instance_id, service_address);

    // 设置命名空间（如果配置了）
    if !registry_config.namespace.is_empty() {
        instance = instance.with_namespace(&registry_config.namespace);
    }

    instance = with_instance_metadata(instance, metadata);

    // 注册服务实例
    backend
        .register(instance.clone())
        .await
        .map_err(|e| format!("Failed to register service: {}", e))?;

    // 记录注册时的 tags 和 metadata，用于调试
    let tags_info: Vec<String> = instance
        .tags
        .iter()
        .map(|(k, v)| format!("{}={}", k, v))
        .collect();
    let metadata_info: Vec<String> = instance
        .metadata
        .custom
        .iter()
        .map(|(k, v)| format!("{}={}", k, v))
        .collect();

    tracing::info!(
        service_type = %service_type,
        instance_id = %instance.instance_id,
        address = %instance.address,
        registry_type = %registry_config.registry_type,
        tags = ?tags_info,
        metadata = ?metadata_info,
        "✅ Service registered with tags and metadata"
    );

    // 创建服务注册器（自动处理心跳和注销）
    // 心跳机制通过 DiscoveryBackend::heartbeat() 统一处理，各后端自行实现
    // 心跳间隔可通过环境变量调整，默认 20 秒（平衡检测速度和开销）
    let heartbeat_interval = crate::discovery::heartbeat_interval_secs(registry_config.ttl);

    let registry = ServiceRegistry::new(backend, instance, heartbeat_interval);

    Ok(registry)
}

/// 服务注册用的发现配置：按后端类型填后端参数，固定健康检查与刷新间隔。
fn registration_discovery_config(
    registry_config: &RegistryConfig,
    service_type: &str,
    backend_type: BackendType,
) -> Result<crate::discovery::DiscoveryConfig, Box<dyn std::error::Error + Send + Sync>> {
    // 创建后端配置
    use serde_json::json;
    use std::collections::HashMap;
    let mut backend_config = HashMap::new();
    match backend_type {
        BackendType::Etcd => {
            backend_config.insert("endpoints".to_string(), json!(registry_config.endpoints));
            backend_config.insert("service_type".to_string(), json!(service_type));
            backend_config.insert("ttl".to_string(), json!(90)); // TTL = 心跳间隔 * 3
        }
        BackendType::Consul => {
            backend_config.insert(
                "url".to_string(),
                json!(
                    registry_config
                        .endpoints
                        .first()
                        .unwrap_or(&"http://localhost:8500".to_string())
                ),
            );
            backend_config.insert("service_type".to_string(), json!(service_type));
        }
        _ => {
            return Err("DNS 和 Mesh 后端不支持服务注册".into());
        }
    }

    use crate::discovery::{DiscoveryConfig, HealthCheckConfig, LoadBalanceStrategy};
    let config = DiscoveryConfig {
        env: crate::config::CORE_ENV,
        backend: backend_type,
        backend_config,
        namespace: None,
        version: None,
        tag_filters: vec![],
        load_balance: LoadBalanceStrategy::ConsistentHash,
        health_check: Some(HealthCheckConfig {
            interval: 10,
            timeout: 5,
            failure_threshold: 3,
            success_threshold: 2,
            path: Some("/health".to_string()),
        }),
        refresh_interval: Some(30),
    };
    Ok(config)
}

/// 把注册元数据写进实例的 tags 与 metadata.custom。
fn with_instance_metadata(
    mut instance: ServiceInstance,
    metadata: Option<std::collections::HashMap<String, String>>,
) -> ServiceInstance {
    // 添加元数据（如果提供了）
    if let Some(metadata) = metadata {
        for (key, value) in metadata {
            // region / zone 是实例元数据的一等字段：按可用区选实例、运维查看都读它们，
            // 只放进 custom 的话后端注册时不会单独登记。
            match key.as_str() {
                "region" => instance.metadata.region = Some(value.clone()),
                "zone" => instance.metadata.zone = Some(value.clone()),
                _ => {}
            }
            // 同时添加到 tags 和 metadata.custom
            // tags 用于 Consul/etcd 的标签过滤
            // metadata.custom 用于其他场景（如 Service Mesh）
            instance = instance.with_tag(key.clone(), value.clone());
            instance.metadata.custom.insert(key, value);
        }
    }
    instance
}

/// 从应用配置创建服务发现器（只用于服务发现，不进行服务注册）
///
/// # 参数
/// * `app_config` - 应用配置
/// * `service_type` - 要发现的服务类型
///
/// # 返回
/// 返回 `ServiceDiscover`（如果配置了 registry），否则返回 None
pub async fn create_discover_from_config(
    consul: &ConsulAgent,
    app_config: &impl RegistryView,
    service_type: &str,
) -> Result<Option<ServiceDiscover>, Box<dyn std::error::Error + Send + Sync>> {
    // 如果配置了 registry，创建服务发现器
    if let Some(registry_config) = &app_config.registry_config() {
        create_discover_from_registry_config(consul, registry_config, service_type)
            .await
            .map(Some)
    } else {
        Ok(None)
    }
}

/// 从注册中心配置创建服务发现器（只用于服务发现，不进行服务注册）
///
/// # 参数
/// * `registry_config` - 注册中心配置
/// * `service_type` - 要发现的服务类型
///
/// # 返回
/// 返回 `ServiceDiscover`
pub async fn create_discover_from_registry_config(
    consul: &ConsulAgent,
    registry_config: &RegistryConfig,
    service_type: &str,
) -> Result<ServiceDiscover, Box<dyn std::error::Error + Send + Sync>> {
    create_discover_from_registry_config_with_filters(consul, registry_config, service_type, None)
        .await
}

/// 从注册中心配置创建服务发现器（支持标签过滤）
///
/// # 参数
/// * `registry_config` - 注册中心配置
/// * `service_type` - 要发现的服务类型
/// * `tag_filters` - 可选的标签过滤器 HashMap（用于根据标签过滤服务实例）
///   例如：`{"svid": "svid.im"}` 只会返回 svid=svid.im 的服务实例
///
/// # 返回
/// 返回 `ServiceDiscover`
pub async fn create_discover_from_registry_config_with_filters(
    consul: &ConsulAgent,
    registry_config: &RegistryConfig,
    service_type: &str,
    tag_filters: Option<std::collections::HashMap<String, String>>,
) -> Result<ServiceDiscover, Box<dyn std::error::Error + Send + Sync>> {
    // 将 RegistryConfig 转换为 BackendType
    let backend_type = match registry_config.registry_type.to_lowercase().as_str() {
        "etcd" => BackendType::Etcd,
        "consul" => BackendType::Consul,
        "dns" => BackendType::Dns,
        "mesh" => BackendType::Mesh,
        _ => {
            return Err(format!(
                "Unsupported registry type: {}",
                registry_config.registry_type
            )
            .into());
        }
    };

    // 如果有标签过滤器，使用 DiscoveryConfig 创建服务发现器
    if let Some(filters) = tag_filters {
        create_filtered_discover(consul, registry_config, service_type, backend_type, filters).await
    } else {
        // 没有标签过滤器，使用默认创建方式
        let (discover, _updater) = DiscoveryFactory::create_with_defaults_with_consul(
            consul,
            crate::config::CORE_ENV,
            backend_type,
            registry_config.endpoints.clone(),
            service_type.to_string(),
        )
        .await
        .map_err(|e| format!("Failed to create service discover: {}", e))?;

        tracing::trace!(
            service_type = %service_type,
            registry_type = %registry_config.registry_type,
            "✅ Service discover created"
        );

        Ok(discover)
    }
}

/// 按标签过滤器建服务发现器；DNS 与 Mesh 后端不支持过滤，退回默认创建方式。
async fn create_filtered_discover(
    consul: &ConsulAgent,
    registry_config: &RegistryConfig,
    service_type: &str,
    backend_type: BackendType,
    filters: std::collections::HashMap<String, String>,
) -> Result<ServiceDiscover, Box<dyn std::error::Error + Send + Sync>> {
    use serde_json::json;
    use std::collections::HashMap;
    let mut backend_config = HashMap::new();
    match backend_type {
        BackendType::Etcd => {
            backend_config.insert("endpoints".to_string(), json!(registry_config.endpoints));
            backend_config.insert("service_type".to_string(), json!(service_type));
        }
        BackendType::Consul => {
            backend_config.insert(
                "url".to_string(),
                json!(
                    registry_config
                        .endpoints
                        .first()
                        .unwrap_or(&"http://localhost:8500".to_string())
                ),
            );
            backend_config.insert("service_type".to_string(), json!(service_type));
        }
        _ => {
            // DNS 和 Mesh 后端不支持标签过滤，使用默认创建方式
            let (discover, _updater) = DiscoveryFactory::create_with_defaults_with_consul(
                consul,
                crate::config::CORE_ENV,
                backend_type,
                registry_config.endpoints.clone(),
                service_type.to_string(),
            )
            .await
            .map_err(|e| format!("Failed to create service discover: {}", e))?;

            tracing::trace!(
                service_type = %service_type,
                registry_type = %registry_config.registry_type,
                "✅ Service discover created (without tag filters, backend doesn't support it)"
            );

            return Ok(discover);
        }
    }

    use crate::discovery::{DiscoveryConfig, LoadBalanceStrategy};
    // 将 HashMap 转换为 TagFilter 向量
    let tag_filters: Vec<TagFilter> = filters
        .into_iter()
        .map(|(key, value)| TagFilter {
            key,
            value: Some(value),
            pattern: Some("exact".to_string()),
        })
        .collect();

    let config = DiscoveryConfig {
        env: crate::config::CORE_ENV,
        backend: backend_type,
        backend_config,
        namespace: None,
        version: None,
        tag_filters,
        load_balance: LoadBalanceStrategy::ConsistentHash,
        health_check: None,
        refresh_interval: Some(
            flare_im_server_runtime::discovery::discovery_refresh_interval_secs(
                crate::config::CORE_ENV,
            ),
        ),
    };

    let (discover, _updater) = DiscoveryFactory::create_discover_with_consul(consul, config)
        .await
        .map_err(|e| format!("Failed to create service discover with filters: {}", e))?;

    tracing::trace!(
        service_type = %service_type,
        registry_type = %registry_config.registry_type,
        "✅ Service discover created with tag filters"
    );

    Ok(discover)
}
