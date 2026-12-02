//! 管理员只读：应用能力开关与应用运行时投影。应用由接口层从已验证的 Staff 上下文取得。

use crate::domain::aggregate::AppRuntimeView;
use crate::domain::aggregate::capability::{AppCapabilitySwitch, Result};
use crate::domain::ports::capability::CapabilityPolicyBackend;
use crate::domain::read_repo::AppRuntimeReader;

pub async fn app_capability_switches(
    policy: &dyn CapabilityPolicyBackend,
    app_id: &str,
) -> Result<Vec<AppCapabilitySwitch>> {
    policy.list_app_switches(app_id).await
}

pub async fn app_runtime<R: AppRuntimeReader + ?Sized>(
    reader: &R,
    app_id: &str,
) -> flare_im_server_runtime::error::Result<Option<AppRuntimeView>> {
    reader.app_runtime(app_id).await
}
