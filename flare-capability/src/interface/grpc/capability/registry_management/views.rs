use flare_im_core_protocol_grpc::capability::*;
use flare_im_core_protocol_grpc::flare::gateway::v1::JsonValue;

use crate::domain::aggregate::JsonDocument;
use crate::domain::aggregate::plugin::{
    DevRegistered, PluginDeploymentRecord, PluginVersion, PresentedAppState,
};

pub(super) fn version_view(row: PluginVersion) -> RegistryVersionView {
    RegistryVersionView {
        plugin_id: row.plugin_id,
        plugin_version: row.plugin_version,
        display_name: row.display_name,
        publisher_id: row.publisher_id,
        manifest_digest: row.manifest_digest,
        kind: row.kind,
        published: Some(row.published),
        revoked: Some(row.revoked),
        suspended: Some(row.suspended),
        created_at: row.created_at,
        updated_at: row.updated_at,
    }
}

pub(super) fn deployment_view(row: PluginDeploymentRecord) -> RegistryDeployment {
    RegistryDeployment {
        deployment_id: row.deployment_id,
        plugin_id: row.plugin_id,
        plugin_version: row.plugin_version,
        manifest_digest: row.manifest_digest,
        artifact_digest: row.artifact_digest,
        grpc_authority: row.grpc_authority,
        healthy_until_ms: row.healthy_until_ms,
        last_error: row.last_error,
        created_at: row.created_at,
        pool: row.pool,
        runner: row.runner,
        desired: row.desired.as_str().to_owned(),
        phase: row.phase.as_str().to_owned(),
        failure: row.failure,
        reported_at: row.reported_at,
    }
}

pub(super) fn state_view(input: PresentedAppState) -> RegistryAppState {
    let row = input.state;
    RegistryAppState {
        app_id: row.app_id,
        binding_id: row.binding_id,
        plugin_id: row.plugin_id,
        plugin_version: row.plugin_version,
        manifest_digest: row.manifest_digest,
        revision: row.revision.to_string(),
        enabled: Some(row.enabled),
        configured: Some(row.configured),
        configuration: Some(json_value(row.configuration)),
        deployment_id: row.deployment_id,
        runtime_revision: row.runtime_revision.to_string(),
        runtime_configuration_digest: row.runtime_configuration_digest,
        runtime_enabled: Some(row.runtime_enabled),
        runtime_healthy_until_ms: row.runtime_healthy_until_ms,
        runtime_error: row.runtime_error,
        runtime_error_detail: row.runtime_error_detail,
        runtime_configuration: row.runtime_configuration.map(json_value),
        runtime_attempts: row.runtime_attempts,
        runtime_next_attempt_ms: row.runtime_next_attempt_ms,
        runtime_enabled_digest: row.runtime_enabled_digest,
        tenant_id: row.tenant_id,
        lifecycle: row.lifecycle.as_str().to_owned(),
        suspended: Some(row.suspended),
        owned: Some(row.owned),
        offline_hold: Some(row.offline_hold),
        export_until_ms: row.export_until_ms,
        approved: Some(RegistryApprovedGrant {
            operations: row.approved.operations.into_iter().collect(),
            permissions: row.approved.permissions.into_iter().collect(),
            data_scopes: row.approved.data_scopes.into_iter().collect(),
        }),
        features: row.features.into_iter().collect(),
        projected_revision: row.projected_revision.to_string(),
        updated_at: row.updated_at,
        configuration_digest: input.configuration_digest,
    }
}

pub(super) fn development_view(input: DevRegistered) -> DevelopmentPluginRegistration {
    DevelopmentPluginRegistration {
        binding_id: input.binding_id,
        deployment_id: input.deployment_id,
        plugin_id: input.plugin_id,
        plugin_version: input.plugin_version,
        manifest_digest: input.manifest_digest,
        revision: input.revision.to_string(),
        changed: Some(input.changed),
    }
}

fn json_value(value: JsonDocument) -> JsonValue {
    JsonValue {
        utf8: value.as_str().as_bytes().to_vec(),
    }
}
