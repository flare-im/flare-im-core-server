//! `flare.control.v1.TenantProjectionUpsert` → 租户投影记录（含校验）。

use flare_grpc_proto::control::{TenantProjectionUpsert, TenantStatus as ProtoStatus};
use flare_im_core_contracts::domain::tenant::{
    TenantCoreQuota, TenantQuota, TenantStatus, is_valid_tenant_id,
};
use flare_im_core_contracts::tenant::normalize_tenant_id;

use crate::domain::aggregate::{TenantProjectionRecord, TenantProjectionValidationError};

impl TryFrom<&TenantProjectionUpsert> for TenantProjectionRecord {
    type Error = TenantProjectionValidationError;

    fn try_from(upsert: &TenantProjectionUpsert) -> Result<Self, TenantProjectionValidationError> {
        let tenant_id = normalize_tenant_id(&upsert.im_tenant_id);
        if !is_valid_tenant_id(&tenant_id) {
            return Err(TenantProjectionValidationError::InvalidTenantId(
                upsert.im_tenant_id.clone(),
            ));
        }
        let status = match ProtoStatus::try_from(upsert.status) {
            Ok(ProtoStatus::Active) => TenantStatus::Active,
            Ok(ProtoStatus::Suspended) => TenantStatus::Suspended,
            Ok(ProtoStatus::Deleting) => TenantStatus::Deleting,
            _ => {
                return Err(TenantProjectionValidationError::InvalidStatus(
                    upsert.status,
                ));
            }
        };
        if upsert.version == 0 {
            return Err(TenantProjectionValidationError::ZeroVersion);
        }
        let settings_json = if upsert.settings_json.is_empty() {
            "{}".to_string()
        } else {
            let value: serde_json::Value = serde_json::from_slice(&upsert.settings_json)
                .map_err(|e| TenantProjectionValidationError::InvalidSettings(e.to_string()))?;
            if !value.is_object() {
                return Err(TenantProjectionValidationError::InvalidSettings(
                    "top-level value is not an object".to_string(),
                ));
            }
            value.to_string()
        };
        let quota = upsert
            .quota
            .as_ref()
            .map(|q| TenantQuota {
                max_users: q.max_users,
                max_groups: q.max_groups,
                max_group_members: q.max_group_members,
                core: q
                    .core
                    .as_ref()
                    .map(|c| TenantCoreQuota {
                        send_qps: c.send_qps,
                        sync_pull_qps: c.sync_pull_qps,
                        max_online_devices_per_user: c.max_online_devices_per_user,
                    })
                    .unwrap_or_default(),
            })
            .unwrap_or_default();

        Ok(Self {
            tenant_id,
            name: upsert.name.trim().to_string(),
            status,
            quota,
            settings_json,
            version: upsert.version,
        })
    }
}

#[cfg(test)]
#[path = "tenant_projection_convert_tests.rs"]
mod tests;
