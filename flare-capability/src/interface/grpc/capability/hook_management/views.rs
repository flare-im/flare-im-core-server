//! Convert the owning Hook service's results to the management contract.
use std::collections::HashMap;

use flare_grpc_proto::capability::*;
use flare_im_server_runtime_gateway::errors::GatewayError;
use flare_proto::common::{Pagination, TimeRange};
use tonic::{Code, Status};

const DEFAULT_HOOK_PAGE: i32 = 100;
const MAX_HOOK_PAGE: i32 = 1000;
const SECRET_CONFIGURED_KEY: &str = "signing_secret_configured";

fn invalid(code: &'static str, message: &str) -> Status {
    GatewayError::rpc_status(Code::InvalidArgument, code, message)
}

fn timestamp_ms(ts: &prost_types::Timestamp) -> i64 {
    ts.seconds
        .saturating_mul(1000)
        .saturating_add(i64::from(ts.nanos) / 1_000_000)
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

pub(super) fn transport_from_http(transport: HookTransportInput) -> HookTransport {
    HookTransport {
        r#type: transport.r#type,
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

fn transport_to_http(transport: HookTransport) -> HookTransportView {
    let secret_configured = transport
        .metadata
        .get(SECRET_CONFIGURED_KEY)
        .is_some_and(|value| value == "true");
    HookTransportView {
        r#type: transport.r#type,
        service_name: transport.service_name,
        endpoint: transport.endpoint,
        registry_type: transport.registry_type,
        namespace: transport.namespace,
        load_balance: transport.load_balance,
        secret_configured: Some(secret_configured),
        headers: HashMap::new(),
        timeout_ms: transport.timeout_ms,
        metadata: HashMap::new(),
    }
}

fn selector_to_http(selector: HookSelector) -> HookScopeSelector {
    HookScopeSelector {
        apps: selector.apps,
        conversation_types: selector.conversation_types,
        message_types: selector.message_types,
    }
}

pub fn hook_http(config: HookConfig) -> ManagedHook {
    ManagedHook {
        hook_id: config.hook_id,
        name: config.name,
        hook_type: config.hook_type,
        app_id: config.app_id,
        order: config.order,
        required: Some(config.required),
        enabled: Some(config.enabled),
        transport: config.transport.map(transport_to_http),
        selector: config.selector.map(selector_to_http),
        created_at: config.created_at.as_ref().map(timestamp_ms),
        updated_at: config.updated_at.as_ref().map(timestamp_ms),
    }
}

pub fn build_test_request(
    request: ProbeManagedHookRequest,
) -> Result<TestHookConfigRequest, Status> {
    if request.hook_id.is_empty() && request.transport.is_none() {
        return Err(invalid(
            "ADMIN_HOOK_TARGET_REQUIRED",
            "hook_id or transport is required",
        ));
    }
    Ok(TestHookConfigRequest {
        hook_id: request.hook_id,
        hook_type: request.hook_type,
        transport: request.transport.map(transport_from_http),
    })
}

pub fn test_http(response: TestHookConfigResponse) -> ManagedHookProbeResult {
    ManagedHookProbeResult {
        outcome: response.outcome,
        latency_ms: response.latency_ms,
        code: response.code,
    }
}

fn point_http(point: HookPointEntry) -> ManagedHookPoint {
    ManagedHookPoint {
        id: point.id,
        hook_type: point.hook_type,
        summary: point.summary,
    }
}

pub fn points_http(response: ListHookPointsResponse) -> ManagedHookPoints {
    ManagedHookPoints {
        points: response.points.into_iter().map(point_http).collect(),
    }
}

fn deployment_hook_http(hook: DeploymentHook) -> DeploymentHookView {
    DeploymentHookView {
        name: hook.name,
        hook_type: hook.hook_type,
        description: hook.description,
        enabled: Some(hook.enabled),
        order: hook.order,
        required: Some(hook.required),
        timeout_ms: hook.timeout_ms,
        target_type: hook.target_type,
        target_endpoint: hook.target_endpoint,
        selector: hook.selector.map(selector_to_http),
    }
}

fn profile_http(profile: HookProfile) -> ManagedHookProfile {
    ManagedHookProfile {
        service: profile.service,
        source: profile.source,
        instance_id: profile.instance_id,
        loaded_at: profile.loaded_at.as_ref().map(timestamp_ms),
        hooks: profile
            .hooks
            .into_iter()
            .map(deployment_hook_http)
            .collect(),
    }
}

pub fn profiles_http(response: ListHookProfilesResponse) -> ManagedHookProfiles {
    ManagedHookProfiles {
        profiles: response.profiles.into_iter().map(profile_http).collect(),
    }
}

pub fn build_list_request(
    app_id: &str,
    query: &ListManagedHooksRequest,
) -> Result<(ListHookConfigsRequest, i32), Status> {
    let limit = hook_page_limit(query.limit)?;
    Ok((
        ListHookConfigsRequest {
            app_id: app_id.to_string(),
            hook_type: query.hook_type.clone().unwrap_or_default(),
            enabled_only: query.enabled_only.unwrap_or(false),
            pagination: Some(Pagination {
                limit,
                ..Default::default()
            }),
        },
        limit,
    ))
}

pub fn hooks_page_http(response: ListHookConfigsResponse, limit: i32) -> ManagedHooksPage {
    let (has_more, total) = response
        .pagination
        .as_ref()
        .map(|pagination| (pagination.has_more, pagination.total_size))
        .unwrap_or((
            false,
            i64::try_from(response.configs.len()).unwrap_or(i64::MAX),
        ));
    ManagedHooksPage {
        hooks: response.configs.into_iter().map(hook_http).collect(),
        limit,
        has_more: Some(has_more),
        total,
    }
}

fn time_range(start: Option<i64>, end: Option<i64>) -> Result<Option<TimeRange>, Status> {
    if let (Some(start), Some(end)) = (start, end)
        && end < start
    {
        return Err(invalid(
            "ADMIN_HOOK_TIME_RANGE_INVALID",
            "end_time must not be earlier than start_time",
        ));
    }
    Ok((start.is_some() || end.is_some()).then_some(TimeRange {
        start_time: start,
        end_time: end,
    }))
}

pub fn build_statistics_request(
    hook_id: &str,
    query: &GetManagedHookStatisticsRequest,
) -> Result<GetHookStatisticsRequest, Status> {
    Ok(GetHookStatisticsRequest {
        hook_id: hook_id.to_string(),
        time_range: time_range(query.start_time, query.end_time)?,
    })
}

pub fn statistics_http(
    hook_id: String,
    statistics: Option<HookStatistics>,
) -> ManagedHookStatistics {
    let statistics = statistics.unwrap_or_default();
    ManagedHookStatistics {
        hook_id,
        total_executions: statistics.total_executions,
        success_count: statistics.success_count,
        failure_count: statistics.failure_count,
        avg_latency_ms: statistics.avg_latency_ms,
        p99_latency_ms: statistics.p99_latency_ms,
        rate_limit_count: statistics.rate_limit_count,
        circuit_break_count: statistics.circuit_break_count,
        error_count_by_code: statistics.error_count_by_code,
    }
}

pub fn build_executions_request(
    hook_id: &str,
    query: &ListManagedHookExecutionsRequest,
) -> Result<(QueryHookExecutionsRequest, i32), Status> {
    let limit = hook_page_limit(query.limit)?;
    Ok((
        QueryHookExecutionsRequest {
            hook_id: hook_id.to_string(),
            message_id: query.message_id.clone().unwrap_or_default(),
            success_only: query.success_only.unwrap_or(false),
            time_range: time_range(query.start_time, query.end_time)?,
            pagination: Some(Pagination {
                limit,
                ..Default::default()
            }),
        },
        limit,
    ))
}

fn execution_http(execution: HookExecution) -> ManagedHookExecution {
    ManagedHookExecution {
        execution_id: execution.execution_id,
        hook_id: execution.hook_id,
        message_id: execution.message_id,
        success: Some(execution.success),
        latency_ms: execution.latency_ms,
        error_code: execution.error_code,
        error_message: execution.error_message,
        executed_at: execution.executed_at.as_ref().map(timestamp_ms),
    }
}

pub fn executions_page_http(
    hook_id: String,
    response: QueryHookExecutionsResponse,
    limit: i32,
) -> ManagedHookExecutionsPage {
    let has_more = response
        .pagination
        .as_ref()
        .is_some_and(|pagination| pagination.has_more);
    ManagedHookExecutionsPage {
        hook_id,
        executions: response
            .executions
            .into_iter()
            .map(execution_http)
            .collect(),
        limit,
        has_more: Some(has_more),
    }
}
