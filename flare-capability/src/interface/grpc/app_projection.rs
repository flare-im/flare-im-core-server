//! `flare.control.v1.AppProjectionService` gRPC 实现（控制面 → 核的应用投影接收端）。
//!
//! - `UpsertApp`：校验 → 按 version 幂等写 `apps`；旧版本返回 `accepted=false`。
//! - `GetVersions`：对账；核不消费功能开关投影，`features_version` 恒为 0。
//! - `UpsertFeatureFlags`：核只有能力开关（`CapabilityAdminService.SetAppCapabilitySwitch`），返回 `Unimplemented`。
//!
//! - `UpsertPlugins`：按 version 幂等替换插件授权投影；接受更新的版本后发应用通知
//!   `flare.plugin.catalog`，在线客户端据此刷新插件目录。
//! - `UpsertClientPolicy`：按 version 幂等写 `app_client_policy`；水位前进时在同一事务里排队
//!   `flare.access` / `flare.release` 通知，由后台中继发出。
//!
//! 所有投影 RPC 均验证登记签发方的控制票据、工作负载的操作授权及应用范围。
//! 内网监听不构成授权。员工不经这里：他们的 Staff 上下文只到 admin-gateway 与管理 RPC。

use std::sync::Arc;

use flare_im_core_protocol_grpc::control::app_projection_service_server::AppProjectionService;
use flare_im_core_protocol_grpc::control::{
    AppProjectionUpsert, AppVersions, ClientPolicyUpsert, CredentialsProjectionUpsert,
    FeatureFlagsProjectionUpsert, GetVersionsRequest, ProjectionAck, ProjectionVersions,
};
use flare_im_core_service_kit::control_auth::{
    CORE_PROJECTION_AUDIENCE, ControlTicketVerifier, require_control_ticket,
};
use flare_im_server_runtime::error::grpc::IntoGrpc;
use tonic::{Request, Response, Status};

use super::convert::app_projection::{client_policy_record, credentials_snapshot};
use crate::application::handlers::command::app_projection::AppProjectionHandler;
use crate::application::handlers::query::app_projection::AppProjectionQueryHandler;
use crate::domain::aggregate::AppProjectionRecord;
use crate::domain::write_repo::AppProjectionRepository;

pub struct AppProjectionGrpcServer<R: AppProjectionRepository + 'static> {
    projections: Arc<AppProjectionHandler<R>>,
    versions: Arc<AppProjectionQueryHandler<R>>,
    control_verifier: Option<ControlTicketVerifier>,
}

impl<R: AppProjectionRepository + 'static> AppProjectionGrpcServer<R> {
    pub fn new(
        projections: Arc<AppProjectionHandler<R>>,
        versions: Arc<AppProjectionQueryHandler<R>>,
        control_verifier: Option<ControlTicketVerifier>,
    ) -> Self {
        Self {
            projections,
            versions,
            control_verifier,
        }
    }
}

impl<R: AppProjectionRepository + 'static> Clone for AppProjectionGrpcServer<R> {
    fn clone(&self) -> Self {
        Self {
            projections: Arc::clone(&self.projections),
            versions: Arc::clone(&self.versions),
            control_verifier: self.control_verifier.clone(),
        }
    }
}

#[tonic::async_trait]
impl<R: AppProjectionRepository + 'static> AppProjectionService for AppProjectionGrpcServer<R> {
    async fn upsert_plugins(
        &self,
        request: Request<flare_im_core_protocol_grpc::control::PluginsProjectionUpsert>,
    ) -> Result<Response<ProjectionAck>, Status> {
        let actor = require_control_ticket(
            &request,
            self.control_verifier.as_ref(),
            CORE_PROJECTION_AUDIENCE,
            "/flare.control.v1.AppProjectionService/UpsertPlugins",
        )?;

        actor.require_app(&request.get_ref().app_id)?;
        let wire = request.into_inner();
        let now = chrono::Utc::now().timestamp_millis();
        let snapshot = flare_im_core_capability_core::plugin::runtime::PluginProjection::from_json(
            &wire.snapshot_json,
            now,
        )
        .map_err(|_| Status::invalid_argument("invalid plugin authorization projection"))?;
        if snapshot.app_id != wire.app_id || snapshot.version != wire.version {
            return Err(Status::invalid_argument(
                "plugin projection binding mismatch",
            ));
        }
        let outcome = self
            .projections
            .replace_plugins(&snapshot)
            .await
            .into_grpc()?;
        Ok(Response::new(ProjectionAck {
            accepted: outcome.accepted,
            current_version: outcome.current_version,
        }))
    }
    async fn upsert_credentials(
        &self,
        request: Request<CredentialsProjectionUpsert>,
    ) -> Result<Response<ProjectionAck>, Status> {
        let actor = require_control_ticket(
            &request,
            self.control_verifier.as_ref(),
            CORE_PROJECTION_AUDIENCE,
            "/flare.control.v1.AppProjectionService/UpsertCredentials",
        )?;

        actor.require_app(&request.get_ref().app_id)?;
        let snapshot = credentials_snapshot(request.into_inner())?;
        let outcome = self
            .projections
            .replace_credentials(&snapshot)
            .await
            .into_grpc()?;
        Ok(Response::new(ProjectionAck {
            accepted: outcome.accepted,
            current_version: outcome.current_version,
        }))
    }
    async fn upsert_client_policy(
        &self,
        request: Request<ClientPolicyUpsert>,
    ) -> Result<Response<ProjectionAck>, Status> {
        let actor = require_control_ticket(
            &request,
            self.control_verifier.as_ref(),
            CORE_PROJECTION_AUDIENCE,
            "/flare.control.v1.AppProjectionService/UpsertClientPolicy",
        )?;

        actor.require_app(&request.get_ref().app_id)?;
        let record = client_policy_record(request.into_inner())?;
        let outcome = self
            .projections
            .apply_client_policy(&record)
            .await
            .into_grpc()?;
        Ok(Response::new(ProjectionAck {
            accepted: outcome.accepted,
            current_version: outcome.current_version,
        }))
    }
    async fn upsert_app(
        &self,
        request: Request<AppProjectionUpsert>,
    ) -> Result<Response<ProjectionAck>, Status> {
        let actor = require_control_ticket(
            &request,
            self.control_verifier.as_ref(),
            CORE_PROJECTION_AUDIENCE,
            "/flare.control.v1.AppProjectionService/UpsertApp",
        )?;

        actor.require_app(&request.get_ref().app_id)?;
        let record = AppProjectionRecord::try_from(request.get_ref())
            .map_err(|e| Status::invalid_argument(e.to_string()))?;
        let outcome = self.projections.apply_app(&record).await.into_grpc()?;
        Ok(Response::new(ProjectionAck {
            accepted: outcome.accepted,
            current_version: outcome.current_version,
        }))
    }

    async fn upsert_feature_flags(
        &self,
        request: Request<FeatureFlagsProjectionUpsert>,
    ) -> Result<Response<ProjectionAck>, Status> {
        let actor = require_control_ticket(
            &request,
            self.control_verifier.as_ref(),
            CORE_PROJECTION_AUDIENCE,
            "/flare.control.v1.AppProjectionService/UpsertFeatureFlags",
        )?;

        let app_id = &request.get_ref().app_id;
        if app_id == "*" {
            if actor.app_id != "*" {
                return Err(Status::permission_denied("control app mismatch"));
            }
        } else {
            actor.require_app(app_id)?;
        }
        Err(Status::unimplemented(
            "flare-im-core does not consume feature flag projections; core capability switches go through CapabilityAdminService.SetAppCapabilitySwitch",
        ))
    }

    /// 核不持有员工角色权限包:只有业务系统的投影接收端实现它(供统一网关 admin 分区)。
    /// 先验签并要求通配 worker 范围,再回 UNIMPLEMENTED,与 `UpsertFeatureFlags` 同样的口径。
    async fn get_versions(
        &self,
        request: Request<GetVersionsRequest>,
    ) -> Result<Response<ProjectionVersions>, Status> {
        let actor = require_control_ticket(
            &request,
            self.control_verifier.as_ref(),
            CORE_PROJECTION_AUDIENCE,
            "/flare.control.v1.AppProjectionService/GetVersions",
        )?;

        let ids = request.into_inner().app_ids;
        if ids.len() > 512 {
            return Err(Status::invalid_argument("too many projection apps"));
        }
        if ids.len() == 1 {
            actor.require_app(&ids[0])?;
        } else if actor.app_id != "*" {
            return Err(Status::permission_denied(
                "multi-app projection read requires platform token",
            ));
        }
        if ids.iter().any(|id| {
            !flare_im_core_contracts::domain::app::is_valid_app_id(id)
                || id != &flare_im_core_contracts::app::normalize_app_id(id)
        }) {
            return Err(Status::invalid_argument("app_ids must be canonical"));
        }
        let versions = self
            .versions
            .versions(&ids)
            .await
            .into_grpc()?
            .into_iter()
            .map(|(app_id, held)| {
                (
                    app_id,
                    AppVersions {
                        app_version: held.app,
                        features_version: 0,
                        credentials_version: held.credentials,
                        plugins_version: held.plugins,
                        client_policy_version: held.client_policy,
                    },
                )
            })
            .collect();
        Ok(Response::new(ProjectionVersions { versions }))
    }
}

#[cfg(test)]
#[path = "app_projection_tests.rs"]
mod tests;
