//! Tenant id normalization: blank and `default` map to the default tenant `"0"`.

pub const DEFAULT_TENANT_ID: &str = "0";

#[inline]
pub fn normalize_tenant_id(tenant_id: impl AsRef<str>) -> String {
    match tenant_id.as_ref().trim() {
        "" | "default" => DEFAULT_TENANT_ID.to_string(),
        tenant_id => tenant_id.to_string(),
    }
}

#[inline]
pub fn normalize_optional_tenant_id(tenant_id: Option<&str>) -> Option<String> {
    tenant_id
        .map(str::trim)
        .filter(|tenant_id| !tenant_id.is_empty())
        .map(normalize_tenant_id)
}
