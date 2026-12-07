//! `flare.control.v1.AppProjectionService` 来件 → 应用投影记录、凭据快照与客户端策略（含校验）。

use flare_im_core_contracts::app::normalize_app_id;
use flare_im_core_contracts::domain::app::{
    AppCoreQuota, AppQuota, AppStatus, ClientBuildPolicy, ClientBuildRange, is_valid_app_id,
};
use flare_im_core_protocol_grpc::control::{
    AppProjectionUpsert, AppStatus as ProtoStatus, ClientPolicyUpsert, CredentialsProjectionUpsert,
};
use flare_im_server_runtime::auth::credential_snapshot::{
    CredentialKeyRecord, CredentialSnapshot, MAX_CREDENTIAL_KEYS,
};
use tonic::Status;

use crate::domain::aggregate::{
    AppProjectionRecord, AppProjectionValidationError, ClientPolicyRecord,
};

impl TryFrom<&AppProjectionUpsert> for AppProjectionRecord {
    type Error = AppProjectionValidationError;

    fn try_from(upsert: &AppProjectionUpsert) -> Result<Self, AppProjectionValidationError> {
        let app_id = normalize_app_id(&upsert.app_id);
        if !is_valid_app_id(&app_id) {
            return Err(AppProjectionValidationError::InvalidAppId(
                upsert.app_id.clone(),
            ));
        }
        let status = match ProtoStatus::try_from(upsert.status) {
            Ok(ProtoStatus::Active) => AppStatus::Active,
            Ok(ProtoStatus::Suspended) => AppStatus::Suspended,
            Ok(ProtoStatus::Deleting) => AppStatus::Deleting,
            _ => {
                return Err(AppProjectionValidationError::InvalidStatus(upsert.status));
            }
        };
        if upsert.version == 0 {
            return Err(AppProjectionValidationError::ZeroVersion);
        }
        let settings_json = if upsert.settings_json.is_empty() {
            "{}".to_string()
        } else {
            let value: serde_json::Value = serde_json::from_slice(&upsert.settings_json)
                .map_err(|e| AppProjectionValidationError::InvalidSettings(e.to_string()))?;
            if !value.is_object() {
                return Err(AppProjectionValidationError::InvalidSettings(
                    "top-level value is not an object".to_string(),
                ));
            }
            value.to_string()
        };
        let quota = upsert
            .quota
            .as_ref()
            .map(|q| AppQuota {
                max_users: q.max_users,
                max_groups: q.max_groups,
                max_group_members: q.max_group_members,
                core: q
                    .core
                    .as_ref()
                    .map(|c| AppCoreQuota {
                        send_qps: c.send_qps,
                        sync_pull_qps: c.sync_pull_qps,
                        max_online_devices_per_user: c.max_online_devices_per_user,
                    })
                    .unwrap_or_default(),
            })
            .unwrap_or_default();

        Ok(Self {
            app_id,
            name: upsert.name.trim().to_string(),
            status,
            quota,
            settings_json,
            version: upsert.version,
        })
    }
}

pub(crate) fn credentials_snapshot(
    req: CredentialsProjectionUpsert,
) -> Result<CredentialSnapshot, Status> {
    let invalid = || Status::invalid_argument("invalid credential projection");
    if !flare_im_core_contracts::domain::app::is_valid_app_id(&req.app_id)
        || req.app_id != flare_im_core_contracts::app::normalize_app_id(&req.app_id)
        || req.keys.len() > MAX_CREDENTIAL_KEYS
    {
        return Err(invalid());
    }
    let keys = req
        .keys
        .into_iter()
        .map(|key| {
            Ok(CredentialKeyRecord {
                key_id: key.key_id,
                service_account_id: key.service_account_id,
                mode: u8::try_from(key.mode).map_err(|_| invalid())?,
                hash: key.hash.try_into().map_err(|_| invalid())?,
                pepper_fingerprint: key.pepper_fingerprint.try_into().map_err(|_| invalid())?,
                scopes: key.scopes,
                expires_at_ms: key.expires_at_ms,
                ip_allow: key.ip_allow,
                revoked: key.revoked,
                service_account_enabled: key.service_account_enabled,
            })
        })
        .collect::<Result<Vec<_>, Status>>()?;
    CredentialSnapshot::new(req.app_id, req.version, keys).map_err(|_| invalid())
}

pub(crate) fn client_policy_record(req: ClientPolicyUpsert) -> Result<ClientPolicyRecord, Status> {
    let build_policies = req
        .build_policies
        .into_iter()
        .map(|(platform, policy)| {
            let blocked = policy
                .blocked
                .into_iter()
                .map(|range| ClientBuildRange {
                    from: range.from,
                    to: range.to,
                })
                .collect();
            (
                platform,
                ClientBuildPolicy {
                    min_build: policy.min_build,
                    min_build_effective_from_ms: policy.min_build_effective_from_ms,
                    blocked,
                },
            )
        })
        .collect();
    ClientPolicyRecord::new(
        req.app_id,
        req.version,
        req.access_serial,
        req.release_generation,
        build_policies,
    )
    .map_err(|e| Status::invalid_argument(e.to_string()))
}

#[cfg(test)]
#[path = "app_projection_tests.rs"]
mod tests;
