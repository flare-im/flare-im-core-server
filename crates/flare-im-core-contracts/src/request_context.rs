//! Request context: reading ids from the gRPC context and carrying it in MQ metadata.

// 重新导出 flare-im-server-runtime 的 context 工具函数
pub use flare_im_server_runtime_base::context_mapping::{
    ctx_to_map as context_to_mq_metadata, map_to_ctx as context_from_mq_metadata,
};

// 从 flare_im_server_runtime 根导入 gRPC 相关函数
pub use flare_im_server_runtime::{
    extract_ctx_from_request_opt as extract_context_opt,
    require_ctx_from_request as require_context,
};

// 从 flare_im_server_runtime_base 导入 context 相关函数
use crate::tenant::normalize_tenant_id;
use flare_im_server_runtime_base::context::Ctx;

// 提供便捷函数
pub fn extract_session_id_from_context(ctx: &Ctx) -> Option<String> {
    ctx.session_id().map(|s: &str| s.to_string())
}

pub fn require_request_id_from_context(ctx: &Ctx) -> Result<String, &'static str> {
    let request_id = ctx.request_id();
    if request_id.is_empty() {
        Err("Request ID is required in context")
    } else {
        Ok(request_id.to_string())
    }
}

pub fn require_tenant_id_from_context(ctx: &Ctx) -> Result<String, &'static str> {
    ctx.tenant_id()
        .filter(|s: &&str| !s.is_empty())
        .map(normalize_tenant_id)
        .ok_or("Tenant ID is required in context")
}

pub fn require_user_id_from_context(ctx: &Ctx) -> Result<String, &'static str> {
    ctx.user_id()
        .filter(|s: &&str| !s.is_empty())
        .map(|s: &str| s.to_string())
        .ok_or("User ID is required in context")
}
