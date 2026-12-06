//! 试调用一个 Hook 目标：走和 Ingest 读库一样的解析（能测通的目标，保存后也加载得了），用样例载荷
//! 调一次，不进发送路径。
use std::sync::Arc;

use flare_im_core_hooks::hooks::{HookDefinition, StoredHook, test_call};
use flare_im_core_service_kit::discovery::GrpcChannelResolver;

use crate::domain::aggregate::{HookConfigError, HookConfigItem, HookConfigResult};
use crate::domain::ports::hook_probe::{HookProbe, HookProbeReport};

/// 样例消息所属的应用。
const TEST_HOOK_APP: &str = "hook-test";
/// 试调用的时限上限：要在管理分区的请求预算（5 秒）内答完，慢目标报超时。
const MAX_TEST_TIMEOUT_MS: u64 = 3_000;

pub struct GrpcHookProbe {
    channels: Arc<GrpcChannelResolver>,
}

impl GrpcHookProbe {
    pub fn new(channels: Arc<GrpcChannelResolver>) -> Self {
        Self { channels }
    }
}

#[async_trait::async_trait]
impl HookProbe for GrpcHookProbe {
    async fn probe(
        &self,
        item: &HookConfigItem,
        request_id: &str,
    ) -> HookConfigResult<HookProbeReport> {
        let definition = StoredHook {
            id: 0,
            app_id: None,
            name: item.name.clone(),
            description: None,
            order: 0,
            timeout_ms: item.timeout_ms as i64,
            require_success: true,
            selector: serde_json::Value::Object(Default::default()),
            transport: serde_json::to_value(&item.transport)
                .map_err(|_| HookConfigError::Internal("Failed to convert hook target".into()))?,
            metadata: None,
        }
        .definition()
        .map_err(|_| HookConfigError::invalid("Invalid target"))?;
        let definition = HookDefinition {
            timeout_ms: definition.timeout_ms.min(MAX_TEST_TIMEOUT_MS),
            ..definition
        };
        // Boxed: the gRPC / webhook transport futures inside `test_call` would otherwise be laid
        // out inline in the caller's future and overflow the default query depth.
        let report = Box::pin(test_call(
            &self.channels,
            &definition,
            TEST_HOOK_APP,
            request_id,
        ))
        .await;
        Ok(HookProbeReport {
            outcome: report.outcome.as_str().to_string(),
            latency_ms: i64::try_from(report.latency.as_millis()).unwrap_or(i64::MAX),
            code: report.code,
        })
    }
}
