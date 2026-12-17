//! 入站 wire → 命令 / 查询，出站读模型 → wire。只做解析、校验与规范化。

use tonic::Status;

pub(super) mod device_binding;
pub(super) mod push;
pub(super) mod push_admin;
pub(super) mod push_trace;
pub(super) mod receipt;

pub(super) fn require_non_empty(value: &str, name: &'static str) -> Result<(), Status> {
    if value.trim().is_empty() {
        return Err(Status::invalid_argument(format!("{name} is required")));
    }
    Ok(())
}
