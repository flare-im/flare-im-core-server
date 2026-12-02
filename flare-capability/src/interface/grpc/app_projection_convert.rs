//! `flare.control.v1.AppProjectionUpsert` → 应用投影记录（含校验）。

use flare_grpc_proto::control::{AppProjectionUpsert, AppStatus as ProtoStatus};
use flare_im_core_contracts::domain::app::{
    AppCoreQuota, AppQuota, AppStatus, is_valid_app_id,
};
use flare_im_core_contracts::app::normalize_app_id;

use crate::domain::aggregate::{AppProjectionRecord, AppProjectionValidationError};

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
                return Err(AppProjectionValidationError::InvalidStatus(
                    upsert.status,
                ));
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

#[cfg(test)]
#[path = "app_projection_convert_tests.rs"]
mod tests;
