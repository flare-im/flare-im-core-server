//! Domain facade for capability dispatch contracts.

pub use flare_im_core_capability_core::{CapabilityDispatchCommand, CapabilityDispatchResult};

use super::error::{CapabilityError, Result};

/// 调度缺应用时的拒绝原因，与其余服务缺应用的报错同一说法（`app required …`，W12-T）。
pub const DISPATCH_APP_REQUIRED: &str = "app required to dispatch a capability";

/// 去掉首尾空白后的应用；缺失或只有空白时为 `None`。调度路径上判断应用与取用应用都按它
/// （`require_dispatch_app`、分发路由），同一个带空白的取值在授权与选路时是同一个应用。
pub fn trimmed_dispatch_app(app_id: Option<&str>) -> Option<&str> {
    app_id
        .map(str::trim)
        .filter(|app_id| !app_id.is_empty())
}

/// 调度命令的应用：缺失或空白即 `PolicyDenied`（gRPC `PERMISSION_DENIED`，与同一命令缺 `user_id`
/// 的拒绝同类），在查路由簿、查授权、调远端插件之前拒绝，不再按应用 "0" 处理
/// （W13-D）。显式的应用 "0" 照常。返回去掉首尾空白后的取值（见 [`trimmed_dispatch_app`]），
/// 不做别的归一化；gRPC 入口已要求规范写法并与签名身份比对，带空白的取值只可能来自其他入口。
pub fn require_dispatch_app(req: &CapabilityDispatchCommand) -> Result<String> {
    trimmed_dispatch_app(req.app_id.as_deref())
        .map(str::to_string)
        .ok_or_else(|| CapabilityError::PolicyDenied(DISPATCH_APP_REQUIRED.into()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn command(app_id: Option<&str>) -> CapabilityDispatchCommand {
        CapabilityDispatchCommand {
            capability_id: "vendorx.do".into(),
            app_id: app_id.map(str::to_string),
            user_id: Some("u1".into()),
            conversation_id: None,
            payload: None,
            request_id: Some("r1".into()),
            message_id: None,
        }
    }

    /// 缺应用（`None`、空串、全空白）以 `app required …` 口径拒绝；带首尾空白的应用按去掉
    /// 空白后的取值返回，显式的 "0" 照常。
    #[test]
    fn the_dispatch_app_is_trimmed_before_it_is_judged_and_used() {
        assert_eq!(
            DISPATCH_APP_REQUIRED,
            "app required to dispatch a capability"
        );
        for app_id in [None, Some(""), Some("  "), Some("\t\n")] {
            let error = require_dispatch_app(&command(app_id)).unwrap_err();
            assert!(
                matches!(&error, CapabilityError::PolicyDenied(reason) if reason == DISPATCH_APP_REQUIRED),
                "{app_id:?}: {error:?}"
            );
        }
        for (app_id, expected) in [
            ("app-a", "app-a"),
            (" app-a ", "app-a"),
            ("\tapp-a", "app-a"),
            ("0", "0"),
        ] {
            assert_eq!(
                require_dispatch_app(&command(Some(app_id))).unwrap(),
                expected,
                "{app_id:?}"
            );
        }
    }
}
