//! Same-Cell static targets for the Gateway's internal gRPC pools.

use flare_im_core_contracts::service_names::{
    CONVERSATION, SIGNALING_ROUTE, STORAGE_READER, SYNC_ORCHESTRATOR,
};
use flare_im_core_service_kit::discovery::RegistryView;
use flare_im_server_runtime::error::Result;

#[derive(Debug, Default)]
pub(crate) struct StaticReadEndpoints {
    pub conversation: Option<String>,
    pub route: Option<String>,
    pub storage_reader: Option<String>,
    pub sync: Option<String>,
}

impl StaticReadEndpoints {
    /// Static mode only: every target must be in the address book `[registry.static.core]`.
    pub(crate) fn resolve(registry: &impl RegistryView) -> Result<Self> {
        if !registry.static_mode() {
            return Ok(Self::default());
        }
        let endpoint = |dependency| registry.static_endpoint(dependency).map(Some);
        Ok(Self {
            conversation: endpoint(CONVERSATION)?,
            route: endpoint(SIGNALING_ROUTE)?,
            storage_reader: endpoint(STORAGE_READER)?,
            sync: endpoint(SYNC_ORCHESTRATOR)?,
        })
    }
}

#[cfg(test)]
mod tests;
