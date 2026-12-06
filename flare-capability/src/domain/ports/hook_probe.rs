//! 试调用一个 Hook 目标：用样例载荷调一次，不进发送路径。
use crate::domain::aggregate::{HookConfigItem, HookConfigResult};

/// 一次试调用的结果。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HookProbeReport {
    pub outcome: String,
    pub latency_ms: i64,
    /// 目标给的拒绝原因码，或失败类别。
    pub code: String,
}

#[async_trait::async_trait]
pub trait HookProbe: Send + Sync {
    /// 目标解析不了（Ingest 也加载不了）为 `InvalidArgument`。
    async fn probe(
        &self,
        item: &HookConfigItem,
        request_id: &str,
    ) -> HookConfigResult<HookProbeReport>;
}
