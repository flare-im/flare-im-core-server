//! 同步编排错误：统一为 `FlareError`，gRPC 层经 `IntoGrpc` / `tonic::Status` 暴露给客户端。

use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode, FlareError};

pub type Result<T> = std::result::Result<T, FlareError>;

pub fn cursor_regression(previous: i64, attempted: i64) -> FlareError {
    ErrorBuilder::new(
        ErrorCode::SyncCursorRegression,
        "同步游标不可回退，请重新拉取快照后再上报",
    )
    .param("previous_seq", previous.to_string())
    .param("attempted_seq", attempted.to_string())
    .details("若多端并发，请以较大 last_seq 为准或触发全量同步".to_string())
    .build_error()
}

pub fn discovery_unavailable(service: &str, cause: impl std::fmt::Display) -> FlareError {
    ErrorBuilder::new(
        ErrorCode::ServiceUnavailable,
        format!("同步依赖服务 `{service}` 不可用，请稍后重试"),
    )
    .param("service", service.to_string())
    .details(cause.to_string())
    .build_error()
}
