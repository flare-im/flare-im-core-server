//! Links the plugin service router of `flare-im-plugin-runtime` into the Capability service.
//!
//! Core keeps admission (projection, operation switches, shared budget) and the keys; this crate
//! only adapts them to the router's directory and maps the router's answers back to the bridge.
use flare_capability::application::handlers::query::service_directory::{
    ServiceAdmissionError, ServiceDirectory,
};
use flare_capability::bootstrap::{
    CapabilityExtensions, ServiceDispatchFactory, ServiceDispatchParts,
};
use flare_capability::capability_core::plugin::{
    runtime::PluginRuntimeSnapshot,
    service::{PluginServiceClaims, PluginServiceResponse},
};
use flare_capability::domain::ports::service_dispatch::{
    PluginServiceDispatch, ServiceDispatchError,
};
use flare_im_core_service_kit::discovery::PluginChannels;
use flare_im_plugin_runtime::service::{PluginServiceRouter, ServiceChannelPort};
use std::sync::Arc;
use tonic::{Code, Status, transport::Channel};

/// The extensions of this binary: the plugin service router.
pub fn extensions() -> CapabilityExtensions {
    CapabilityExtensions {
        service_dispatch: Some(Arc::new(PluginHostServiceRouter)),
    }
}

/// Builds [`PluginServiceRouter`] from Core's admission, keys and channel pool.
pub struct PluginHostServiceRouter;

impl ServiceDispatchFactory for PluginHostServiceRouter {
    fn build(&self, parts: ServiceDispatchParts) -> Arc<dyn PluginServiceDispatch> {
        Arc::new(RouterDispatch(PluginServiceRouter::new(
            Arc::new(Directory(parts.directory)),
            parts.calls,
            parts.runtimes,
            parts.signer,
            Arc::new(ServiceChannelPoolAdapter(parts.plugin_channels)),
        )))
    }
}

struct ServiceChannelPoolAdapter(Arc<PluginChannels>);

impl ServiceChannelPort for ServiceChannelPoolAdapter {
    fn channel(&self, authority: &str) -> Result<Channel, String> {
        self.0.resolve(authority)
    }
}

struct RouterDispatch(PluginServiceRouter);

#[async_trait::async_trait]
impl PluginServiceDispatch for RouterDispatch {
    async fn dispatch(
        &self,
        runtime_token: &str,
        request_id: &str,
        bytes: &[u8],
    ) -> Result<PluginServiceResponse, ServiceDispatchError> {
        self.0
            .dispatch(runtime_token, request_id, bytes)
            .await
            .map_err(|status| dispatch_error(&status))
    }
}

/// Unavailable and deadline answers leave the provider's outcome unknown; a closed feature is
/// named so the caller can tell its user; anything else is a refusal.
fn dispatch_error(status: &Status) -> ServiceDispatchError {
    match status.code() {
        Code::Unavailable | Code::DeadlineExceeded => ServiceDispatchError::OutcomeUnknown,
        Code::PermissionDenied
            if status.message() == flare_im_plugin_runtime::service::FEATURE_DISABLED =>
        {
            ServiceDispatchError::FeatureDisabled
        }
        _ => ServiceDispatchError::Refused,
    }
}

struct Directory(Arc<ServiceDirectory>);

fn admission_status(error: ServiceAdmissionError) -> Status {
    match error {
        ServiceAdmissionError::Unavailable(message) => Status::unavailable(message),
        ServiceAdmissionError::Denied(message) => Status::permission_denied(message),
        ServiceAdmissionError::Exhausted(message) => Status::resource_exhausted(message),
    }
}

#[tonic::async_trait]
impl flare_im_plugin_runtime::service::ServiceDirectory for Directory {
    async fn snapshot(&self, app: &str) -> Result<Arc<PluginRuntimeSnapshot>, Status> {
        self.0.snapshot(app).await.map_err(admission_status)
    }
    async fn check_policy(&self, app: &str, operation: &str) -> Result<(), Status> {
        self.0
            .check_policy(app, operation)
            .await
            .map_err(admission_status)
    }
    async fn reserve_service(
        &self,
        claims: &PluginServiceClaims,
        origin_request: &str,
    ) -> Result<(), Status> {
        self.0
            .reserve_service(claims, origin_request)
            .await
            .map_err(admission_status)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_unavailable_and_deadline_leave_the_outcome_unknown() {
        for code in [Code::Unavailable, Code::DeadlineExceeded] {
            assert_eq!(
                dispatch_error(&Status::new(code, "x")),
                ServiceDispatchError::OutcomeUnknown
            );
        }
        for code in [
            Code::PermissionDenied,
            Code::ResourceExhausted,
            Code::InvalidArgument,
            Code::FailedPrecondition,
            Code::Internal,
        ] {
            assert_eq!(
                dispatch_error(&Status::new(code, "x")),
                ServiceDispatchError::Refused
            );
        }
        assert_eq!(
            dispatch_error(&Status::permission_denied(
                flare_im_plugin_runtime::service::FEATURE_DISABLED
            )),
            ServiceDispatchError::FeatureDisabled
        );
    }

    #[test]
    fn this_binary_links_the_service_router() {
        assert!(extensions().service_dispatch.is_some());
        assert!(CapabilityExtensions::default().service_dispatch.is_none());
    }
}
