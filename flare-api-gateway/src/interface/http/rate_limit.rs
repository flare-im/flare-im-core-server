//! API Gateway 的请求限流（`FLARE_CORE_API_GATEWAY_RATE_LIMIT_*`）。
//!
//! 网关进程一个令牌桶：每秒补 `RATE_LIMIT_RPS` 个令牌，最多存 `RATE_LIMIT_BURST` 个（至少 1
//! 个）；拿不到令牌的请求直接回 429（`RATE_LIMITED`，带 `Retry-After: 1`），不进鉴权，也不
//! 碰下游。只按进程计数，不分租户与来源：网关在 Edge 之后，来源地址都是 Edge。`/health`
//! 不计入，限流时健康检查照常。`RATE_LIMIT_ENABLED=false` 时不挂这一层。

use std::time::Instant;

use axum::Router;
use axum::extract::{Request, State};
use axum::http::{HeaderValue, header::RETRY_AFTER};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use flare_im_core_service_kit::gateway::RateLimitConfig;
use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode};
use flare_im_server_runtime::http::HttpApiError;

use crate::application::rate_limiter::RequestRateLimiter;

/// 不计入限流的路径：健康检查。
const UNLIMITED_PATHS: &[&str] = &["/health"];

/// 按配置给路由挂上限流层；关闭时原样返回。
pub fn with_request_rate_limit(router: Router, config: &RateLimitConfig) -> Router {
    match RequestRateLimiter::from_config(config) {
        Some(limiter) => {
            tracing::info!(
                requests_per_second = config.requests_per_second,
                burst_capacity = config.burst_capacity,
                "API Gateway request rate limit enabled"
            );
            router.layer(axum::middleware::from_fn_with_state(
                limiter,
                limit_requests,
            ))
        }
        None => {
            tracing::warn!("API Gateway request rate limit is disabled");
            router
        }
    }
}

async fn limit_requests(
    State(limiter): State<RequestRateLimiter>,
    request: Request,
    next: Next,
) -> Response {
    if UNLIMITED_PATHS.contains(&request.uri().path()) || limiter.try_acquire(Instant::now()) {
        return next.run(request).await;
    }
    let mut response = HttpApiError(
        ErrorBuilder::new(ErrorCode::HttpTooManyRequests, "RATE_LIMITED")
            .details("gateway request rate limit exceeded; retry later")
            .build_error(),
    )
    .into_response();
    response
        .headers_mut()
        .insert(RETRY_AFTER, HeaderValue::from_static("1"));
    response
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::{Body, to_bytes};
    use axum::http::StatusCode;
    use axum::routing::get;
    use std::sync::Arc;
    use tower::ServiceExt;

    async fn status(router: &Router, path: &str) -> (StatusCode, Option<String>, String) {
        let response = router
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .uri(path)
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let retry_after = response
            .headers()
            .get(RETRY_AFTER)
            .map(|value| value.to_str().unwrap().to_string());
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        (
            status,
            retry_after,
            String::from_utf8_lossy(&body).into_owned(),
        )
    }

    /// 超过突发容量的请求回 429，不进入路由；健康检查不计入、也不被拒。修复前这些变量只被
    /// 解析与校验，没有任何一层使用，请求从不被限流。
    #[tokio::test]
    async fn requests_beyond_the_burst_get_429_and_health_is_not_limited() {
        let config = RateLimitConfig {
            enabled: true,
            requests_per_second: 1,
            burst_capacity: 2,
        };
        let reached = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = reached.clone();
        let router = Router::new()
            .route(
                "/api/v1/x",
                get(move || {
                    counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    async { "ok" }
                }),
            )
            .route("/health", get(|| async { "OK" }));
        let router = with_request_rate_limit(router, &config);

        for _ in 0..2 {
            assert_eq!(status(&router, "/api/v1/x").await.0, StatusCode::OK);
        }
        let (code, retry_after, body) = status(&router, "/api/v1/x").await;
        assert_eq!(code, StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(retry_after.as_deref(), Some("1"));
        assert!(body.contains("RATE_LIMITED"), "{body}");
        assert_eq!(reached.load(std::sync::atomic::Ordering::SeqCst), 2);
        for _ in 0..5 {
            assert_eq!(status(&router, "/health").await.0, StatusCode::OK);
        }
    }
}
