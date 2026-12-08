//! Workload access to the plugin registry via operation-bound control tickets.
use std::sync::Arc;

use base64::{Engine, engine::general_purpose::STANDARD};
use flare_im_core_capability_core::plugin::data::DataRequest;
use flare_im_core_protocol_grpc::capability::{GenericRequest, GenericResponse};
use flare_im_core_service_kit::control_auth::{
    CORE_PROJECTION_AUDIENCE, ControlTicketVerifier, require_control_ticket,
};
use flare_im_server_runtime::auth::management::DEPLOYMENT_SCOPE_APP;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tonic::{Request, Response, Status};

use super::service::CapabilityGrpcServer;
use crate::application::handlers::command::plugin_reconcile::PluginReconciler;
use crate::application::handlers::command::plugin_registry::{
    PluginRegistryHandler, RegistryWriteRecord,
};
use crate::domain::aggregate::plugin::{
    DeploymentFilter, DeploymentRegistration, DeploymentReport, DesiredAppState, DevAppFlag,
    DevRegistration, PluginRegistryError, RunnerIdentity, VersionFilter, VersionKey,
    VersionStateChange, WebBundleApproval, WebBundleFilter, WebBundleRef,
};

const VERSION_SET_STATE: &str = "flare.extension.v1.plugin_version.set_state";
const VERSION_LIST: &str = "flare.extension.v1.plugin_version.list";
const VERSION_GET: &str = "flare.extension.v1.plugin_version.get";
const VERSION_ASSET: &str = "flare.extension.v1.plugin_version.asset";
/// The platform's review approved a web bundle of a version.
const WEB_BUNDLE_ATTACH: &str = "flare.extension.v1.plugin_web_bundle.attach";
/// The platform withdrew a web bundle; final.
const WEB_BUNDLE_WITHDRAW: &str = "flare.extension.v1.plugin_web_bundle.withdraw";
const WEB_BUNDLE_LIST: &str = "flare.extension.v1.plugin_web_bundle.list";
const DEPLOYMENT_REGISTER: &str = "flare.extension.v1.plugin_deployment.register";
const DEPLOYMENT_LIST: &str = "flare.extension.v1.plugin_deployment.list";
/// The platform no longer wants a deployment; its runner drains and stops it.
const DEPLOYMENT_STOP: &str = "flare.extension.v1.plugin_deployment.stop";
/// A runner's deployments; the first page claims the unclaimed ones of its pool.
const RUNNER_ASSIGNMENTS: &str = "flare.extension.v1.plugin_runner.list_assignments";
/// What a runner learned about one of its deployments.
const RUNNER_REPORT: &str = "flare.extension.v1.plugin_runner.report_deployment";
const CONFIG_PREPARE: &str = "flare.extension.v1.plugin_config.prepare";
const CONFIG_PUT: &str = "flare.extension.v1.plugin_config.put";
const CONFIG_GET: &str = "flare.extension.v1.plugin_config.get";
const STATUS_GET: &str = "flare.extension.v1.plugin_app_status.get";
/// An app migration's disabled state for one deployment; Core signs and delivers it.
const RUNTIME_APPLY: &str = "flare.extension.v1.plugin_runtime.apply";
/// One step of a platform data job (export, app migration); Core signs and forwards it.
const DATA_CALL: &str = "flare.extension.v1.plugin_data.call";
const DEV_REGISTER: &str = "flare.extension.v1.plugin_dev.register";
const DEV_FLAG_APP: &str = "flare.extension.v1.plugin_dev.flag_app";

/// Token app of a deployment-scope assertion.
const ANY_APP: &str = "*";
const DEFAULT_VERSION_PAGE: i64 = 200;
const RUNNER_PAGE: i64 = 100;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Access {
    Read,
    Write,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Scope {
    Deployment,
    Application,
}

#[derive(Debug, Clone, Copy)]
pub(super) struct OperationSpec {
    access: Access,
    scope: Scope,
    machine_only: bool,
    /// Refused unless Capability was started in development mode.
    development: bool,
}

pub(super) fn spec_of(operation: &str) -> Option<OperationSpec> {
    let (access, scope, machine_only) = match operation {
        VERSION_SET_STATE | DEPLOYMENT_REGISTER | DEPLOYMENT_STOP | DEV_FLAG_APP
        | WEB_BUNDLE_ATTACH | WEB_BUNDLE_WITHDRAW => (Access::Write, Scope::Deployment, false),
        // Runners poll and report all the time; the deployment rows are their record.
        RUNNER_ASSIGNMENTS | RUNNER_REPORT => (Access::Write, Scope::Deployment, true),
        VERSION_LIST | VERSION_GET | VERSION_ASSET | DEPLOYMENT_LIST | WEB_BUNDLE_LIST => {
            (Access::Read, Scope::Deployment, false)
        }
        CONFIG_PUT | DEV_REGISTER => (Access::Write, Scope::Application, false),
        CONFIG_GET | STATUS_GET => (Access::Read, Scope::Application, false),
        CONFIG_PREPARE | RUNTIME_APPLY | DATA_CALL => (Access::Write, Scope::Application, true),
        _ => return None,
    };
    Some(OperationSpec {
        access,
        scope,
        machine_only,
        development: matches!(operation, DEV_REGISTER | DEV_FLAG_APP),
    })
}

enum Caller {
    Worker { subject: String, app: String },
}

impl Caller {
    fn actor(&self) -> &str {
        match self {
            Self::Worker { subject, .. } => subject,
        }
    }

    fn require_deployment(&self) -> Result<(), Status> {
        let deployment = match self {
            Self::Worker { app, .. } => app == ANY_APP,
        };
        deployment
            .then_some(())
            .ok_or_else(|| Status::permission_denied("deployment workload required"))
    }

    /// The runner the operator named in this caller's grant.
    fn runner(&self) -> Result<RunnerIdentity, Status> {
        match self {
            Self::Worker { subject, .. } => RunnerIdentity::from_subject(subject)
                .ok_or_else(|| Status::permission_denied("plugin runner required")),
        }
    }

    fn require_application(&self, app_id: &str) -> Result<(), Status> {
        match self {
            Self::Worker { app, .. } if app == ANY_APP || app == app_id => Ok(()),
            Self::Worker { .. } => Err(Status::permission_denied("control app mismatch")),
        }
    }
}

pub(super) fn into_status(error: PluginRegistryError) -> Status {
    match &error {
        PluginRegistryError::Invalid(reason) => Status::invalid_argument(reason.clone()),
        PluginRegistryError::IdempotencyConflict => {
            flare_im_server_runtime::gateway::errors::GatewayError::rpc_status(
                tonic::Code::AlreadyExists,
                "IDEMPOTENCY_CONFLICT",
                "idempotency key already used",
            )
        }
        PluginRegistryError::NotFound => Status::not_found(error.to_string()),
        PluginRegistryError::Conflict(reason) => Status::failed_precondition(reason.clone()),
        PluginRegistryError::Denied(reason) => Status::permission_denied(reason.clone()),
        PluginRegistryError::Unavailable => Status::unavailable(error.to_string()),
    }
}

fn parse<T: DeserializeOwned>(payload: &[u8]) -> Result<T, Status> {
    serde_json::from_slice(payload)
        .map_err(|_| Status::invalid_argument("invalid plugin registry request"))
}

fn answer(request_id: String, value: &impl Serialize) -> Result<Response<GenericResponse>, Status> {
    let bytes =
        serde_json::to_vec(value).map_err(|_| Status::internal("plugin registry answer"))?;
    Ok(Response::new(GenericResponse {
        ok: true,
        request_id,
        payload: Some(prost_types::Any {
            type_url: "PayloadJson".to_owned(),
            value: bytes,
        }),
        error_code: String::new(),
        error_message: String::new(),
    }))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SetState {
    plugin_id: String,
    plugin_version: String,
    #[serde(flatten)]
    change: VersionStateChange,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ListVersions {
    plugin_id: Option<String>,
    query: Option<String>,
    updated_since: Option<i64>,
    limit: Option<i64>,
    offset: Option<i64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct GetVersion {
    plugin_id: Option<String>,
    plugin_version: Option<String>,
    manifest_digest: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct GetAsset {
    plugin_id: String,
    plugin_version: String,
    path: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PutConfig {
    #[serde(flatten)]
    desired: DesiredAppState,
    /// An app moved to this deployment: its facts start over there.
    #[serde(default)]
    deployment_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct GetConfig {
    app_id: String,
    binding_id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct GetStatus {
    app_id: Option<String>,
    app_ids: Option<Vec<String>>,
    binding_ids: Option<Vec<String>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct DeploymentRef {
    deployment_id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RunnerPage {
    #[serde(default)]
    cursor: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ApplyRuntime {
    app_id: String,
    binding_id: String,
    deployment_id: String,
    revision: i64,
}

impl CapabilityGrpcServer {
    pub fn with_plugin_registry(
        mut self,
        registry: Arc<PluginRegistryHandler>,
        control_verifier: Option<ControlTicketVerifier>,
    ) -> Self {
        self.plugin_registry = Some(registry);
        self.control_verifier = control_verifier;
        self
    }

    /// The convergence task, for the process to run.
    pub(crate) fn plugin_reconciler(&self) -> Option<Arc<PluginReconciler>> {
        self.plugin_registry
            .as_ref()
            .and_then(|registry| registry.reconciler().cloned())
    }

    fn registry_caller(&self, request: &Request<GenericRequest>) -> Result<Caller, Status> {
        let actor = require_control_ticket(
            request,
            self.control_verifier.as_ref(),
            CORE_PROJECTION_AUDIENCE,
            &request.get_ref().operation,
        )?;
        Ok(Caller::Worker {
            subject: actor.subject,
            app: actor.app_id,
        })
    }

    /// `spec` was found for this request's operation. A write leaves an execution record: the
    /// actor, and the reason the staff context signed or the worker stated; the platform keeps the
    /// intent.
    pub(super) async fn administer_registry(
        &self,
        request: Request<GenericRequest>,
        spec: OperationSpec,
    ) -> Result<Response<GenericResponse>, Status> {
        let caller = self.registry_caller(&request)?;
        let registry = self
            .plugin_registry
            .clone()
            .ok_or_else(|| Status::failed_precondition("plugin registry needs a database"))?;
        if spec.development {
            registry.require_development().map_err(into_status)?;
        }
        if spec.scope == Scope::Deployment {
            caller.require_deployment()?;
        }
        let body = request.into_inner();
        let operation = body.operation.clone();
        let request_id = body.request_id.clone();
        let stated_actor = body.metadata.get("actor").cloned();
        let stated_reason = body.metadata.get("reason").cloned();
        let payload = body
            .payload
            .ok_or_else(|| Status::invalid_argument("payload required"))?
            .value;
        let (app, value) = run(&registry, &caller, &operation, payload).await?;
        if spec.access == Access::Write && !spec.machine_only {
            registry
                .record_write(RegistryWriteRecord {
                    app_id: &app,
                    actor_id: stated_actor.as_deref().unwrap_or(caller.actor()),
                    operation: &operation,
                    request_id: &request_id,
                    reason: stated_reason.as_deref(),
                })
                .await;
        }
        answer(request_id, &value)
    }
}

async fn run(
    registry: &PluginRegistryHandler,
    caller: &Caller,
    operation: &str,
    payload: Vec<u8>,
) -> Result<(String, Value), Status> {
    match operation {
        VERSION_SET_STATE | VERSION_LIST | VERSION_GET | VERSION_ASSET => {
            run_version(registry, operation, payload).await
        }
        WEB_BUNDLE_ATTACH | WEB_BUNDLE_WITHDRAW | WEB_BUNDLE_LIST | DEPLOYMENT_REGISTER
        | DEPLOYMENT_LIST | DEPLOYMENT_STOP | DEV_FLAG_APP => {
            run_distribution(registry, operation, payload).await
        }
        RUNNER_ASSIGNMENTS | RUNNER_REPORT => {
            run_runner(registry, caller.runner()?, operation, payload).await
        }
        CONFIG_PREPARE | CONFIG_PUT | CONFIG_GET | STATUS_GET | RUNTIME_APPLY | DATA_CALL
        | DEV_REGISTER => run_application(registry, caller, operation, payload).await,
        _ => Err(Status::unimplemented("unknown plugin registry operation")),
    }
}

async fn run_version(
    registry: &PluginRegistryHandler,
    operation: &str,
    payload: Vec<u8>,
) -> Result<(String, Value), Status> {
    let deployment = DEPLOYMENT_SCOPE_APP.to_owned();
    let value = |serialized: serde_json::Result<Value>| {
        serialized.map_err(|_| Status::internal("plugin registry answer"))
    };
    match operation {
        VERSION_SET_STATE => {
            let input: SetState = parse(&payload)?;
            let row = registry
                .commands
                .set_state(&input.plugin_id, &input.plugin_version, &input.change)
                .await
                .map_err(into_status)?;
            Ok((deployment, value(serde_json::to_value(row))?))
        }
        VERSION_LIST => {
            let input: ListVersions = parse(&payload)?;
            let items = registry
                .queries
                .versions(VersionFilter {
                    plugin_id: input.plugin_id,
                    query: input.query,
                    updated_since: input.updated_since,
                    limit: input.limit.unwrap_or(DEFAULT_VERSION_PAGE),
                    offset: input.offset.unwrap_or(0),
                })
                .await
                .map_err(into_status)?;
            Ok((deployment, json!({"items": items})))
        }
        VERSION_GET => {
            let input: GetVersion = parse(&payload)?;
            let key = match (input.manifest_digest, input.plugin_id, input.plugin_version) {
                (Some(digest), None, None) => VersionKey::Digest(digest),
                (None, Some(plugin_id), Some(plugin_version)) => VersionKey::Release {
                    plugin_id,
                    plugin_version,
                },
                _ => return Err(Status::invalid_argument("name a release or a digest")),
            };
            let detail = registry.queries.version(&key).await.map_err(into_status)?;
            Ok((deployment, value(serde_json::to_value(detail))?))
        }
        VERSION_ASSET => {
            let input: GetAsset = parse(&payload)?;
            let asset = registry
                .queries
                .asset(&input.plugin_id, &input.plugin_version, &input.path)
                .await
                .map_err(into_status)?;
            Ok((
                deployment,
                json!({
                    "digest": asset.digest,
                    "mediaType": asset.media_type,
                    "bytesBase64": STANDARD.encode(&asset.bytes),
                }),
            ))
        }
        _ => Err(Status::unimplemented("unknown plugin registry operation")),
    }
}

async fn run_distribution(
    registry: &PluginRegistryHandler,
    operation: &str,
    payload: Vec<u8>,
) -> Result<(String, Value), Status> {
    let deployment = DEPLOYMENT_SCOPE_APP.to_owned();
    let value = |serialized: serde_json::Result<Value>| {
        serialized.map_err(|_| Status::internal("plugin registry answer"))
    };
    match operation {
        WEB_BUNDLE_ATTACH => {
            let input: WebBundleApproval = parse(&payload)?;
            let row = registry
                .commands
                .attach_web_bundle(&input)
                .await
                .map_err(into_status)?;
            Ok((deployment, value(serde_json::to_value(row))?))
        }
        WEB_BUNDLE_WITHDRAW => {
            let input: WebBundleRef = parse(&payload)?;
            let row = registry
                .commands
                .withdraw_web_bundle(&input)
                .await
                .map_err(into_status)?;
            Ok((deployment, value(serde_json::to_value(row))?))
        }
        WEB_BUNDLE_LIST => {
            let input: WebBundleFilter = parse(&payload)?;
            let items = registry
                .queries
                .web_bundles(&input)
                .await
                .map_err(into_status)?;
            Ok((deployment, json!({"items": items})))
        }
        DEPLOYMENT_REGISTER => {
            let input: DeploymentRegistration = parse(&payload)?;
            let row = registry
                .commands
                .register_deployment(&input)
                .await
                .map_err(into_status)?;
            Ok((deployment, value(serde_json::to_value(row))?))
        }
        DEPLOYMENT_STOP => {
            let input: DeploymentRef = parse(&payload)?;
            let row = registry
                .commands
                .stop_deployment(&input.deployment_id)
                .await
                .map_err(into_status)?;
            Ok((deployment, value(serde_json::to_value(row))?))
        }
        DEPLOYMENT_LIST => {
            let input: DeploymentFilter = parse(&payload)?;
            let items = registry
                .queries
                .deployments(&input)
                .await
                .map_err(into_status)?;
            Ok((deployment, json!({"items": items})))
        }
        DEV_FLAG_APP => {
            let input: DevAppFlag = parse(&payload)?;
            registry
                .commands
                .flag_development_app(&input)
                .await
                .map_err(into_status)?;
            Ok((deployment, json!({})))
        }
        _ => Err(Status::unimplemented("unknown plugin registry operation")),
    }
}

async fn run_runner(
    registry: &PluginRegistryHandler,
    runner: RunnerIdentity,
    operation: &str,
    payload: Vec<u8>,
) -> Result<(String, Value), Status> {
    let deployment = DEPLOYMENT_SCOPE_APP.to_owned();
    match operation {
        RUNNER_ASSIGNMENTS => {
            let input: RunnerPage = parse(&payload)?;
            let items = registry
                .commands
                .runner_assignments(&runner, input.cursor.as_deref(), RUNNER_PAGE)
                .await
                .map_err(into_status)?;
            let cursor = (items.len() as i64 == RUNNER_PAGE)
                .then(|| items.last().map(|item| item.deployment_id.clone()))
                .flatten();
            Ok((deployment, json!({"items": items, "cursor": cursor})))
        }
        RUNNER_REPORT => {
            let input: DeploymentReport = parse(&payload)?;
            let row = registry
                .commands
                .report_deployment(&runner, &input)
                .await
                .map_err(into_status)?;
            Ok((
                deployment,
                json!({"deploymentId": row.deployment_id, "desired": row.desired}),
            ))
        }
        _ => Err(Status::unimplemented("unknown plugin registry operation")),
    }
}

async fn run_application(
    registry: &PluginRegistryHandler,
    caller: &Caller,
    operation: &str,
    payload: Vec<u8>,
) -> Result<(String, Value), Status> {
    let deployment = DEPLOYMENT_SCOPE_APP.to_owned();
    let value = |serialized: serde_json::Result<Value>| {
        serialized.map_err(|_| Status::internal("plugin registry answer"))
    };
    match operation {
        CONFIG_PREPARE => {
            let desired: DesiredAppState = parse(&payload)?;
            caller.require_application(&desired.app_id)?;
            let prepared = registry
                .commands
                .prepare_config(&desired)
                .await
                .map_err(into_status)?;
            Ok((desired.app_id, value(serde_json::to_value(prepared))?))
        }
        CONFIG_PUT => {
            let input: PutConfig = parse(&payload)?;
            caller.require_application(&input.desired.app_id)?;
            let app = input.desired.app_id.clone();
            let row = registry
                .put_config(&input.desired, input.deployment_id)
                .await
                .map_err(into_status)?;
            Ok((app, value(serde_json::to_value(row))?))
        }
        CONFIG_GET => {
            let input: GetConfig = parse(&payload)?;
            caller.require_application(&input.app_id)?;
            let row = registry
                .queries
                .state(&input.app_id, &input.binding_id)
                .await
                .map_err(into_status)?;
            Ok((input.app_id, value(serde_json::to_value(row))?))
        }
        STATUS_GET => {
            let input: GetStatus = parse(&payload)?;
            let apps = match (input.app_id, input.app_ids) {
                (Some(app), None) => {
                    caller.require_application(&app)?;
                    vec![app]
                }
                (None, Some(apps)) if matches!(caller, Caller::Worker { .. }) => {
                    caller.require_deployment()?;
                    apps
                }
                _ => return Err(Status::invalid_argument("name one application")),
            };
            let items = registry
                .queries
                .states(&apps, input.binding_ids.as_deref())
                .await
                .map_err(into_status)?;
            Ok((deployment, json!({"items": items})))
        }
        RUNTIME_APPLY => {
            let input: ApplyRuntime = parse(&payload)?;
            caller.require_application(&input.app_id)?;
            registry
                .reconciler()
                .ok_or_else(|| Status::unavailable("plugin runtime delivery is not configured"))?
                .deliver_disabled(
                    &input.app_id,
                    &input.binding_id,
                    &input.deployment_id,
                    input.revision,
                )
                .await
                .map_err(into_status)?;
            Ok((input.app_id, json!({})))
        }
        DATA_CALL => {
            let input: DataRequest = parse(&payload)?;
            caller.require_application(&input.app_id)?;
            let app = input.app_id.clone();
            let answer = registry
                .reconciler()
                .ok_or_else(|| Status::unavailable("plugin runtime delivery is not configured"))?
                .forward_data(&input)
                .await
                .map_err(into_status)?;
            Ok((app, answer))
        }
        DEV_REGISTER => {
            let input: DevRegistration = parse(&payload)?;
            caller.require_application(&input.app_id)?;
            let app = input.app_id.clone();
            let registered = registry
                .commands
                .register_development(input)
                .await
                .map_err(into_status)?;
            Ok((app, value(serde_json::to_value(registered))?))
        }
        _ => Err(Status::unimplemented("unknown plugin registry operation")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_operation_has_one_scope_and_runtime_delivery_is_machine_only() {
        for operation in [
            VERSION_SET_STATE,
            VERSION_LIST,
            VERSION_GET,
            VERSION_ASSET,
            WEB_BUNDLE_ATTACH,
            WEB_BUNDLE_WITHDRAW,
            WEB_BUNDLE_LIST,
            DEPLOYMENT_REGISTER,
            DEPLOYMENT_LIST,
            DEPLOYMENT_STOP,
            RUNNER_ASSIGNMENTS,
            RUNNER_REPORT,
            DEV_FLAG_APP,
        ] {
            assert_eq!(spec_of(operation).unwrap().scope, Scope::Deployment);
        }
        for operation in [
            CONFIG_PUT,
            CONFIG_GET,
            STATUS_GET,
            RUNTIME_APPLY,
            DATA_CALL,
            DEV_REGISTER,
        ] {
            assert_eq!(spec_of(operation).unwrap().scope, Scope::Application);
        }
        assert!(spec_of(RUNTIME_APPLY).unwrap().machine_only);
        assert!(spec_of(DATA_CALL).unwrap().machine_only);
        assert!(spec_of(RUNNER_ASSIGNMENTS).unwrap().machine_only);
        assert!(spec_of(RUNNER_REPORT).unwrap().machine_only);
        assert!(!spec_of(DEPLOYMENT_STOP).unwrap().machine_only);
        assert!(!spec_of(CONFIG_PUT).unwrap().machine_only);
        assert!(spec_of("flare.extension.v1.hook_config.get").is_none());
    }

    #[test]
    fn only_the_dev_operations_need_development_mode() {
        assert!(spec_of(DEV_REGISTER).unwrap().development);
        assert!(spec_of(DEV_FLAG_APP).unwrap().development);
        assert!(!spec_of(CONFIG_PUT).unwrap().development);
    }
}

#[cfg(test)]
mod runner_tests {
    use super::*;

    #[test]
    fn only_a_runner_named_by_its_grant_reaches_the_runner_operations() {
        let worker = |subject: &str| Caller::Worker {
            subject: subject.into(),
            app: ANY_APP.into(),
        };
        assert_eq!(
            worker("runner:default:host-1").runner().unwrap().pool,
            "default"
        );
        assert!(worker("flare-im-console").runner().is_err());
    }
}
