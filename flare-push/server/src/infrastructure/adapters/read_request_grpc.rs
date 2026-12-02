//! 出站读请求的身份。

use flare_im_core_contracts::Ctx;
use flare_im_server_runtime::{
    client::{forward_signed_context, request_with_context as with_metadata},
    error::{ErrorBuilder, ErrorCode, FlareError},
};

/// 调用方元数据，另把记录的签名身份（broker-isolated 下每条记录都以本服务身份重新签过）原样
/// 转发：会话服务与 Storage Reader 的读接口以签名为准，服务身份按应用读取。记录没有签名时不发：
/// 对端只收签名的调用。
pub(crate) fn request_with_context<T>(
    payload: T,
    ctx: &Ctx,
) -> Result<tonic::Request<T>, FlareError> {
    let mut request = with_metadata(payload, ctx);
    match forward_signed_context(&mut request, ctx) {
        Ok(true) => Ok(request),
        Ok(false) => Err(unsigned_read("the record carries no signed context")),
        Err(status) => Err(unsigned_read(status.message())),
    }
}

fn unsigned_read(reason: &str) -> FlareError {
    tracing::warn!(reason, "push read refused: no signed context to forward");
    ErrorBuilder::new(
        ErrorCode::AuthenticationFailed,
        format!("signed context required: {reason}"),
    )
    .build_error()
}
