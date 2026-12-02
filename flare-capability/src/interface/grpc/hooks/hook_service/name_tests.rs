//! 创建与改名时的名称规则（`validate_hook_name`）：在查库之前就拒绝。仓储指向不监听的端口，
//! 规则放过的请求会走到存储并失败，所以 INVALID_ARGUMENT 只能来自名称校验。

use super::*;
use crate::domain::aggregate::MAX_HOOK_NAME_CHARS;
use flare_im_server_runtime::context::{Context, Ctx};
use tonic::Code;

fn governance() -> HookServiceServer {
    HookServiceServer::new(Arc::new(PostgresHookConfigRepository::unconnected()))
}

fn trusted<T>(payload: T) -> Request<T> {
    let ctx: Ctx = Arc::new(
        Context::with_request_id("req-1")
            .with_tenant_id("tenant-a")
            .with_user_id("employee-1"),
    );
    let mut request = Request::new(payload);
    request.extensions_mut().insert(ctx);
    request
}

fn create(name: &str) -> CreateHookConfigRequest {
    CreateHookConfigRequest {
        name: name.into(),
        hook_type: "pre_send".into(),
        // 平台范围：应用 Hook 在名称校验之前就回 FAILED_PRECONDITION。
        tenant_id: String::new(),
        order: 900,
        transport: Some(HookTransport {
            r#type: "webhook".into(),
            endpoint: "http://127.0.0.1:9/hook".into(),
            timeout_ms: 1000,
            ..Default::default()
        }),
        ..Default::default()
    }
}

const BAD_NAMES: [&str; 5] = [
    "dlp\nINFO forged line",
    "dlp\r\nWARN x",
    "dlp\t",
    "dlp\u{1b}[31m",
    "dlp\u{85}",
];

#[tokio::test]
async fn create_rejects_control_characters_and_over_long_names_before_storage() {
    let governance = governance();
    let too_long = "n".repeat(MAX_HOOK_NAME_CHARS + 1);
    for name in BAD_NAMES.into_iter().chain([too_long.as_str()]) {
        let status = governance
            .grpc_create_hook_config(trusted(create(name)))
            .await
            .unwrap_err();
        assert_eq!(status.code(), Code::InvalidArgument, "{name:?}: {status:?}");
        assert!(status.message().starts_with("name must"), "{status:?}");
        assert!(!status.message().contains("dlp"), "{status:?}");
    }
    // 同一请求换成合规名称（含中文与空格、恰好 128 个字符）就过了校验，止于存储。
    for name in ["内容审核 v2", "n".repeat(MAX_HOOK_NAME_CHARS).as_str()] {
        let status = governance
            .grpc_create_hook_config(trusted(create(name)))
            .await
            .unwrap_err();
        assert_eq!(status.code(), Code::Internal, "{name:?}: {status:?}");
    }
}

#[tokio::test]
async fn renaming_follows_the_same_rule_and_keeping_the_name_does_not() {
    let governance = governance();
    let update = |name: &str| UpdateHookConfigRequest {
        hook_id: "7".into(),
        name: name.into(),
        ..Default::default()
    };
    for name in BAD_NAMES {
        let status = governance
            .grpc_update_hook_config(trusted(update(name)))
            .await
            .unwrap_err();
        assert_eq!(status.code(), Code::InvalidArgument, "{name:?}: {status:?}");
    }
    // 不改名（name 为空）或改成合规名称：照常去库里找这一行。
    for name in ["", "dlp-v2"] {
        let status = governance
            .grpc_update_hook_config(trusted(update(name)))
            .await
            .unwrap_err();
        assert_eq!(status.code(), Code::Internal, "{name:?}: {status:?}");
    }
}
