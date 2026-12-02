//! 进程内扩展注册的 operation handler 表：`ExtensionPlugin.Call` 按 `operation` 最长前缀选 handler。

use std::sync::Arc;

use tokio::sync::RwLock;

use crate::domain::aggregate::capability::DynExtensionOperationHandler;

#[derive(Clone, Default)]
pub struct ExtensionOperationRegistry {
    handlers: Arc<RwLock<Vec<DynExtensionOperationHandler>>>,
}

impl ExtensionOperationRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn register(&self, handler: DynExtensionOperationHandler) {
        let mut guard = self.handlers.write().await;
        // 相同 id 视为替换（便于热重载 / 重启注册）。
        if let Some(pos) = guard.iter().position(|h| h.id() == handler.id()) {
            guard[pos] = handler;
        } else {
            guard.push(handler);
        }
    }

    pub async fn handler_ids(&self) -> Vec<String> {
        self.handlers
            .read()
            .await
            .iter()
            .map(|h| h.id().to_string())
            .collect()
    }

    /// 最长前缀匹配；未命中返回 `None`。
    pub async fn resolve(&self, operation: &str) -> Option<DynExtensionOperationHandler> {
        let guard = self.handlers.read().await;
        let mut best: Option<(usize, DynExtensionOperationHandler)> = None;
        for h in guard.iter() {
            for prefix in h.operation_prefixes() {
                if operation.starts_with(prefix) {
                    let len = prefix.len();
                    if best.as_ref().map(|(n, _)| len > *n).unwrap_or(true) {
                        best = Some((len, h.clone()));
                    }
                }
            }
        }
        best.map(|(_, h)| h)
    }
}
