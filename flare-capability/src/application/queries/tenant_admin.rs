//! 管理员只读：租户能力开关与租户运行时投影。租户由接口层从已验证的 Staff 上下文取得。

use crate::domain::aggregate::TenantRuntimeView;
use crate::domain::aggregate::capability::{Result, TenantCapabilitySwitch};
use crate::domain::ports::capability::CapabilityPolicyBackend;
use crate::domain::read_repo::TenantRuntimeReader;

pub async fn tenant_capability_switches(
    policy: &dyn CapabilityPolicyBackend,
    tenant_id: &str,
) -> Result<Vec<TenantCapabilitySwitch>> {
    policy.list_tenant_switches(tenant_id).await
}

pub async fn tenant_runtime<R: TenantRuntimeReader + ?Sized>(
    reader: &R,
    tenant_id: &str,
) -> flare_im_server_runtime::error::Result<Option<TenantRuntimeView>> {
    reader.tenant_runtime(tenant_id).await
}
