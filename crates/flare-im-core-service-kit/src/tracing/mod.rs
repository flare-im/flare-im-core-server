//! 日志与 trace 初始化
//!
//! 实现落在 [flare_im_server_runtime::telemetry]；本模块把 `observability` 段映射为 subscriber 选项，
//! 是 Core 各服务进程唯一的初始化入口（由 [`crate::config::start`] 调用）：
//!
//! * `observability.logging.level` / `format`（`text` | `json`）；
//! * `observability.tracing.otlp_endpoint` 非空时启用 OTLP trace exporter，服务名取
//!   `observability.tracing.service_name`，未设置时用可执行文件名（两者默认取 `OTEL_*` 约定变量）。
//!
//! JSON 日志与 OTLP 是同一个全局 subscriber 上的两个 layer，可同时开启。
//! 返回的 [TracingGuard] 须持有到服务退出：释放时导出批处理队列里最后一批 span。

use std::time::Duration;

use flare_im_server_runtime::error::{FlareError, Result};
use flare_im_server_runtime::{LogFormat, LoggingSubscriberOptions, OtlpTracingOptions};

const OTLP_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);

/// 按 `observability` 段初始化全局 subscriber（日志级别与格式、可选 OTLP 导出）。
pub fn init_tracing(
    observability: &flare_im_server_runtime::config::Observability,
) -> Result<TracingGuard> {
    let logging = LoggingSubscriberOptions {
        level: observability.logging.level.clone(),
        format: match observability.logging.format {
            flare_im_server_runtime::config::LogFormat::Text => LogFormat::Text,
            flare_im_server_runtime::config::LogFormat::Json => LogFormat::Json,
        },
        ..LoggingSubscriberOptions::default()
    };
    let otlp = observability
        .tracing
        .otlp_endpoint
        .as_deref()
        .map(str::trim)
        .filter(|e| !e.is_empty())
        .map(|endpoint| {
            let service_name = observability
                .tracing
                .service_name
                .clone()
                .filter(|n| !n.trim().is_empty())
                .unwrap_or_else(executable_name);
            OtlpTracingOptions::new(service_name, endpoint)
        });
    flare_im_server_runtime::init_tracing_subscriber(Some(&logging), otlp.as_ref())
        .map_err(|error| FlareError::system(format!("tracing initialization failed: {error}")))?;
    Ok(TracingGuard {
        otlp_enabled: otlp.is_some(),
    })
}

/// 服务生命周期内持有；释放时关闭 OTLP exporter 并导出剩余 span（最多等待 5 秒）。
#[must_use = "hold the guard until the service stops so the last spans are exported"]
#[derive(Debug)]
pub struct TracingGuard {
    otlp_enabled: bool,
}

impl Drop for TracingGuard {
    fn drop(&mut self) {
        if !self.otlp_enabled {
            return;
        }
        let shutdown = || flare_im_server_runtime::shutdown_tracing(OTLP_SHUTDOWN_TIMEOUT);
        // exporter 的 gRPC 通道由 tokio 运行时驱动：多线程运行时里让出当前工作线程，
        // 否则（单线程或无运行时）直接调用，最坏情况按超时返回，不会挂死退出流程。
        let result = match tokio::runtime::Handle::try_current() {
            Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
                tokio::task::block_in_place(shutdown)
            }
            _ => shutdown(),
        };
        if let Err(error) = result {
            tracing::warn!(%error, "OTLP exporter shutdown did not complete");
        }
    }
}

fn executable_name() -> String {
    std::env::current_exe()
        .ok()
        .and_then(|path| {
            path.file_stem()
                .map(|stem| stem.to_string_lossy().into_owned())
        })
        .filter(|name| !name.is_empty())
        .unwrap_or_else(|| "flare-im-core".to_string())
}
