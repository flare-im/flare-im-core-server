//! Hook 管理契约与应用层命令、查询、结果之间的转换。
use std::collections::HashMap;
use std::time::SystemTime;

use flare_im_core_hooks::hooks::HookPointDescriptor;
use flare_im_core_protocol_grpc::capability::*;
use flare_im_server_runtime::gateway::errors::GatewayError;
use tonic::{Code, Status};

use crate::application::commands::hook_config::HookCommandOutcome;
use crate::application::queries::hook_config::HookConfigPage;
use crate::domain::aggregate::{
    DeploymentHookSummary, HookConfigItem, HookDeploymentProfile, HookExecutionStatistics,
    HookSelectorConfig, HookTransportConfig, HookTransportRequest, StoredHookConfig,
    StoredHookExecution,
};
use crate::domain::ports::hook_probe::HookProbeReport;

const DEFAULT_HOOK_PAGE: i32 = 100;
const MAX_HOOK_PAGE: i32 = 1000;

fn invalid(code: &'static str, message: &str) -> Status {
    GatewayError::rpc_status(Code::InvalidArgument, code, message)
}

pub fn hook_page_limit(requested: Option<i32>) -> Result<i32, Status> {
    match requested {
        None => Ok(DEFAULT_HOOK_PAGE),
        Some(limit) if limit < 1 => Err(invalid(
            "ADMIN_PAGE_LIMIT_INVALID",
            "limit must be between 1 and 1000",
        )),
        Some(limit) => Ok(limit.min(MAX_HOOK_PAGE)),
    }
}

pub fn check_time_range(start: Option<i64>, end: Option<i64>) -> Result<(), Status> {
    if let (Some(start), Some(end)) = (start, end)
        && end < start
    {
        return Err(invalid(
            "ADMIN_HOOK_TIME_RANGE_INVALID",
            "end_time must not be earlier than start_time",
        ));
    }
    Ok(())
}

pub fn require_probe_target(request: &ProbeManagedHookRequest) -> Result<(), Status> {
    if request.hook_id.is_empty() && request.transport.is_none() {
        return Err(invalid(
            "ADMIN_HOOK_TARGET_REQUIRED",
            "hook_id or transport is required",
        ));
    }
    Ok(())
}

pub(super) fn transport_request(transport: HookTransportInput) -> HookTransportRequest {
    HookTransportRequest {
        kind: transport.r#type,
        service_name: transport.service_name,
        endpoint: transport.endpoint,
        registry_type: transport.registry_type,
        namespace: transport.namespace,
        load_balance: transport.load_balance,
        secret: transport.secret.unwrap_or_default(),
        headers: transport.headers.into_iter().collect(),
        timeout_ms: transport.timeout_ms,
        metadata: transport.metadata.into_iter().collect(),
    }
}

pub(super) fn selector_config(selector: HookScopeSelector) -> HookSelectorConfig {
    HookSelectorConfig {
        apps: selector.apps,
        conversation_types: selector.conversation_types,
        message_types: selector.message_types,
    }
}

fn selector_view(selector: &HookSelectorConfig) -> HookScopeSelector {
    HookScopeSelector {
        apps: selector.apps.clone(),
        conversation_types: selector.conversation_types.clone(),
        message_types: selector.message_types.clone(),
    }
}

/// 只写不读：签名密钥、自定义头与 gRPC metadata 的取值都不读回，只说明密钥是否已设置。
fn transport_view(transport: &HookTransportConfig, timeout_ms: u64) -> HookTransportView {
    let timeout_ms = timeout_ms as i32;
    match transport {
        HookTransportConfig::Grpc {
            endpoint,
            service_name,
            registry_type,
            namespace,
            load_balance,
            ..
        } => HookTransportView {
            r#type: "grpc".to_string(),
            service_name: service_name.clone().unwrap_or_default(),
            endpoint: endpoint.clone().unwrap_or_default(),
            registry_type: registry_type.clone().unwrap_or_default(),
            namespace: namespace.clone().unwrap_or_default(),
            load_balance: load_balance
                .as_ref()
                .map(|lb| format!("{lb:?}"))
                .unwrap_or_default(),
            secret_configured: Some(false),
            headers: HashMap::new(),
            timeout_ms,
            metadata: HashMap::new(),
        },
        HookTransportConfig::Webhook { endpoint, .. } => HookTransportView {
            r#type: "webhook".to_string(),
            service_name: String::new(),
            endpoint: endpoint.clone(),
            registry_type: String::new(),
            namespace: String::new(),
            load_balance: String::new(),
            secret_configured: Some(transport.secret_configured()),
            headers: HashMap::new(),
            timeout_ms,
            metadata: HashMap::new(),
        },
    }
}

fn hook_view(
    hook_id: String,
    app_id: String,
    hook_type: String,
    item: &HookConfigItem,
) -> ManagedHook {
    let now = chrono::Utc::now().timestamp_millis();
    ManagedHook {
        hook_id,
        name: item.name.clone(),
        hook_type,
        app_id,
        order: item.order,
        required: Some(item.require_success),
        enabled: Some(item.enabled),
        transport: Some(transport_view(&item.transport, item.timeout_ms)),
        selector: Some(selector_view(&item.selector)),
        created_at: Some(now),
        updated_at: Some(now),
    }
}

pub fn hook_http(stored: StoredHookConfig) -> ManagedHook {
    hook_view(
        stored.id.to_string(),
        stored.app_id.unwrap_or_default(),
        stored.hook_type,
        &stored.item,
    )
}

/// 命令结果编码成幂等回执；重放时入口按操作的应答类型解码。
pub(super) fn encode_receipt(outcome: &HookCommandOutcome) -> Vec<u8> {
    use prost::Message as _;
    match outcome {
        HookCommandOutcome::Saved {
            id,
            app_id,
            hook_type,
            item,
        } => ManagedHookDetail {
            hook: Some(hook_view(
                id.to_string(),
                app_id.clone(),
                hook_type.clone(),
                item,
            )),
        }
        .encode_to_vec(),
        HookCommandOutcome::Deleted { hook_id, deleted } => DeleteManagedHookResult {
            hook_id: hook_id.clone(),
            deleted: Some(*deleted),
        }
        .encode_to_vec(),
        HookCommandOutcome::StatusSet {
            hook_id,
            enabled,
            updated,
        } => ManagedHookStatus {
            hook_id: hook_id.clone(),
            enabled: Some(*enabled),
            updated: Some(*updated),
        }
        .encode_to_vec(),
    }
}

pub fn test_http(report: HookProbeReport) -> ManagedHookProbeResult {
    ManagedHookProbeResult {
        outcome: report.outcome,
        latency_ms: report.latency_ms,
        code: report.code,
    }
}

pub fn points_http(points: &[HookPointDescriptor]) -> ManagedHookPoints {
    ManagedHookPoints {
        points: points
            .iter()
            .map(|point| ManagedHookPoint {
                id: point.id.to_string(),
                hook_type: point.hook_type.to_string(),
                summary: point.summary.to_string(),
            })
            .collect(),
    }
}

fn deployment_hook_http(hook: DeploymentHookSummary) -> DeploymentHookView {
    DeploymentHookView {
        selector: Some(selector_view(&hook.selector)),
        name: hook.name,
        hook_type: hook.hook_type,
        description: hook.description,
        enabled: Some(hook.enabled),
        order: hook.order,
        required: Some(hook.required),
        timeout_ms: hook.timeout_ms,
        target_type: hook.target_type,
        target_endpoint: hook.target_endpoint,
    }
}

pub fn profiles_http(profiles: Vec<HookDeploymentProfile>) -> ManagedHookProfiles {
    ManagedHookProfiles {
        profiles: profiles
            .into_iter()
            .map(|profile| ManagedHookProfile {
                service: profile.service,
                source: profile.source,
                instance_id: profile.instance_id,
                loaded_at: Some(profile.loaded_at_ms),
                hooks: profile
                    .hooks
                    .into_iter()
                    .map(deployment_hook_http)
                    .collect(),
            })
            .collect(),
    }
}

pub fn hooks_page_http(page: HookConfigPage, limit: i32) -> ManagedHooksPage {
    ManagedHooksPage {
        hooks: page.configs.into_iter().map(hook_http).collect(),
        limit,
        has_more: Some(page.has_more),
        total: page.total,
    }
}

/// 计数按采样权重估计；Hook 没有限流，限流次数为 0。
pub fn statistics_http(
    hook_id: String,
    statistics: HookExecutionStatistics,
) -> ManagedHookStatistics {
    ManagedHookStatistics {
        hook_id,
        total_executions: statistics.total_executions,
        success_count: statistics.success_count,
        failure_count: statistics.failure_count,
        avg_latency_ms: statistics.avg_latency_ms,
        p99_latency_ms: statistics.p99_latency_ms,
        rate_limit_count: 0,
        circuit_break_count: statistics.circuit_open_count,
        error_count_by_code: statistics.error_count_by_code,
    }
}

/// `hook_id` 回请求里的写法。
fn execution_http(hook_id: &str, execution: StoredHookExecution) -> ManagedHookExecution {
    let executed_at = execution
        .executed_at
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default();
    ManagedHookExecution {
        execution_id: execution.execution_id,
        hook_id: hook_id.to_string(),
        message_id: execution.message_id.unwrap_or_default(),
        success: Some(execution.success),
        latency_ms: execution.latency_ms.unwrap_or_default(),
        error_code: execution.error_code.unwrap_or_default(),
        error_message: execution.error_message.unwrap_or_default(),
        executed_at: Some(i64::try_from(executed_at.as_millis()).unwrap_or(i64::MAX)),
    }
}

pub fn executions_page_http(
    hook_id: String,
    executions: Vec<StoredHookExecution>,
    has_more: bool,
    limit: i32,
) -> ManagedHookExecutionsPage {
    ManagedHookExecutionsPage {
        executions: executions
            .into_iter()
            .map(|execution| execution_http(&hook_id, execution))
            .collect(),
        hook_id,
        limit,
        has_more: Some(has_more),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message as _;

    const SECRET: &str = "w12w-never-read-back";
    const HEADER_VALUE: &str = "Bearer w13h-header-never-read-back";
    const METADATA_VALUE: &str = "w13h-metadata-never-read-back";

    fn item(transport: HookTransportConfig) -> HookConfigItem {
        HookConfigItem {
            name: "wh".into(),
            description: None,
            enabled: true,
            order: 900,
            timeout_ms: 5_000,
            require_success: true,
            selector: HookSelectorConfig::default(),
            transport,
            metadata: HashMap::new(),
        }
    }

    /// 读回的配置不带签名密钥、自定义头与 gRPC metadata 的取值（W11-S1 F5、W13H）：应答编码后的
    /// 字节里也找不到它们，只说明密钥已设置。
    #[test]
    fn write_only_values_are_never_read_back() {
        let webhook = |secret: Option<&str>| {
            item(HookTransportConfig::Webhook {
                endpoint: "http://127.0.0.1:9/hook".into(),
                secret: secret.map(str::to_string),
                headers: HashMap::from([("Authorization".into(), HEADER_VALUE.into())]),
            })
        };
        let grpc = item(HookTransportConfig::Grpc {
            endpoint: Some("http://127.0.0.1:9".into()),
            service_name: None,
            registry_type: None,
            namespace: None,
            load_balance: None,
            metadata: HashMap::from([("x-api-key".into(), METADATA_VALUE.into())]),
        });
        for (item, configured) in [
            (webhook(Some(SECRET)), true),
            (webhook(None), false),
            (grpc, false),
        ] {
            let view = hook_view("7".into(), "app-a".into(), "pre_send".into(), &item);
            let transport = view.transport.as_ref().unwrap();
            assert_eq!(transport.secret_configured, Some(configured));
            let bytes = view.encode_to_vec();
            for value in [SECRET, HEADER_VALUE, METADATA_VALUE] {
                assert!(
                    !bytes
                        .windows(value.len())
                        .any(|window| window == value.as_bytes()),
                    "a write-only value is read back"
                );
            }
        }
    }
}
