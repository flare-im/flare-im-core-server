use std::collections::HashSet;

use flare_im_core_contracts::Ctx;
use flare_im_core_protocol_grpc_types::common::Message;

/// 扩展路由规则：按应用、消息类型控制 Hook 是否执行。
#[derive(Clone, Debug, Default)]
pub struct ExtensionRouting {
    app_allowlist: HashSet<String>,
    hook_message_type_allowlist: HashSet<i32>,
}

impl ExtensionRouting {
    pub fn new(app_allowlist: Vec<String>, hook_message_type_allowlist: Vec<i32>) -> Self {
        Self {
            app_allowlist: app_allowlist.into_iter().collect(),
            hook_message_type_allowlist: hook_message_type_allowlist.into_iter().collect(),
        }
    }

    pub fn allows_hook_for_message(&self, ctx: &Ctx, message: &Message) -> bool {
        self.allows_app(ctx)
            && (self.hook_message_type_allowlist.is_empty()
                || self
                    .hook_message_type_allowlist
                    .contains(&message.message_type))
    }

    /// 应用白名单。上下文缺应用时放行到 Hook 执行，由 `HookExecutionService` 以「缺应用」拒绝发送：
    /// 既不按应用 "0" 查白名单，也不能因此跳过必需的 Hook（W12-T）。
    fn allows_app(&self, ctx: &Ctx) -> bool {
        if self.app_allowlist.is_empty() {
            return true;
        }
        match ctx.app_id().filter(|app_id| !app_id.trim().is_empty()) {
            Some(app_id) => self.app_allowlist.contains(app_id),
            None => true,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::ExtensionRouting;
    use flare_im_core_contracts::Ctx;
    use flare_im_core_protocol_grpc_types::common::Message;
    use flare_im_server_runtime::Context;

    fn test_ctx(app_id: &str) -> Ctx {
        Arc::new(
            Context::with_request_id("trace-routing-test")
                .with_user_id("user-routing-test")
                .with_app_id(app_id),
        )
    }

    #[test]
    fn allows_all_when_no_allowlists() {
        let routing = ExtensionRouting::new(vec![], vec![]);
        let ctx = test_ctx("app-a");
        let msg = Message {
            message_type: 100,
            ..Default::default()
        };
        assert!(routing.allows_hook_for_message(&ctx, &msg));
    }

    #[test]
    fn app_filter_blocks_hook() {
        let routing = ExtensionRouting::new(vec!["app-b".to_string()], vec![]);
        let ctx = test_ctx("app-a");
        let msg = Message {
            message_type: 100,
            ..Default::default()
        };
        assert!(!routing.allows_hook_for_message(&ctx, &msg));
    }

    /// 缺应用不按应用 "0" 查白名单：白名单里有 "0" 也不因此放行，白名单里没有也不因此跳过
    /// 必需的 Hook；交给 Hook 执行以「缺应用」拒绝。显式的应用 "0" 照常按白名单判定。
    #[test]
    fn missing_app_is_not_matched_as_app_zero() {
        let msg = Message {
            message_type: 100,
            ..Default::default()
        };
        let no_app: Ctx = Arc::new(Context::with_request_id("trace-routing-test"));
        let blank_app = test_ctx("  ");

        let zero_only = ExtensionRouting::new(vec!["0".to_string()], vec![]);
        assert!(zero_only.allows_hook_for_message(&test_ctx("0"), &msg));
        assert!(!zero_only.allows_hook_for_message(&test_ctx("app-a"), &msg));

        let other_only = ExtensionRouting::new(vec!["app-b".to_string()], vec![]);
        assert!(!other_only.allows_hook_for_message(&test_ctx("0"), &msg));
        for ctx in [&no_app, &blank_app] {
            assert!(other_only.allows_hook_for_message(ctx, &msg));
        }
    }

    #[test]
    fn message_type_allowlist_works() {
        let routing = ExtensionRouting::new(vec![], vec![7]);
        let ctx = test_ctx("app-any");
        let allowed_msg = Message {
            message_type: 7,
            ..Default::default()
        };
        let blocked_msg = Message {
            message_type: 8,
            ..Default::default()
        };
        assert!(routing.allows_hook_for_message(&ctx, &allowed_msg));
        assert!(!routing.allows_hook_for_message(&ctx, &blocked_msg));
    }
}
