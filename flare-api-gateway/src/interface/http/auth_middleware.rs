use std::sync::Arc;

use axum::{
    extract::{Extension, OriginalUri, Request},
    middleware::Next,
    response::Response,
};
use flare_im_core_service_kit::gateway_auth::{
    AppRuntimeGuard, auth_error_response, authenticate_http_request,
};
use flare_im_core_usage::UsageRecorder;
use flare_im_server_runtime::{AuthenticatedPrincipal, TokenValidator};

const GATEWAY_NAME: &str = "api-gateway";

/// `api.calls` 的路由组维度：`/api/v1/<group>/...` 的分组段，封闭取值。
fn route_group(request: &Request) -> &'static str {
    let path = request
        .extensions()
        .get::<OriginalUri>()
        .map_or_else(|| request.uri().path(), |original| original.path());
    match path
        .strip_prefix("/api/v1/")
        .and_then(|rest| rest.split('/').next())
    {
        Some("medias") => "media",
        Some("messages") => "messages",
        Some("conversations") => "conversations",
        Some("presence") => "presence",
        Some("devices") => "devices",
        _ => "other",
    }
}

pub async fn gateway_auth_middleware(
    Extension(validator): Extension<Arc<dyn TokenValidator>>,
    Extension(app_guard): Extension<AppRuntimeGuard>,
    request: Request,
    next: Next,
) -> Response {
    match authenticate_http_request(&validator, request, GATEWAY_NAME).await {
        Ok(request) => {
            let app = request
                .extensions()
                .get::<AuthenticatedPrincipal>()
                .and_then(|principal| principal.app_id.as_deref());
            match app_guard.admit(app).await {
                Ok(()) => {
                    // 用量计数点（`api.calls`）：通过鉴权与应用闸门的请求按应用与路由组计一次。
                    // 记录器由启动层以 Extension 注入；单测里没有就不计。
                    if let (Some(app), Some(usage)) =
                        (app, request.extensions().get::<UsageRecorder>())
                    {
                        usage.api_call(app, route_group(&request));
                    }
                    next.run(request).await
                }
                Err(err) => auth_error_response(err, GATEWAY_NAME),
            }
        }
        Err(err) => auth_error_response(err, GATEWAY_NAME),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        Router,
        body::Body,
        http::{Request, StatusCode},
        routing::get,
    };
    use flare_im_core_contracts::domain::app::{
        AppQuota, AppRuntimeSnapshot, AppStatus,
    };
    use flare_im_core_service_kit::app_runtime::{
        AppAccessPolicy, AppRuntimeCache, AppRuntimeCacheOptions, AppRuntimeSource,
    };
    use flare_im_server_runtime::{AuthError, AuthenticatedPrincipal, TokenValidationRequest};
    use tower::ServiceExt;

    struct AcceptToken;

    #[async_trait::async_trait]
    impl TokenValidator for AcceptToken {
        async fn validate(
            &self,
            _request: TokenValidationRequest,
        ) -> Result<AuthenticatedPrincipal, AuthError> {
            Ok(AuthenticatedPrincipal {
                user_id: "user-a".into(),
                app_id: Some("app-a".into()),
                device_id: None,
                app_id: None,
                expires_at: None,
                scopes: Vec::new(),
                metadata: Default::default(),
            })
        }
    }

    struct RuntimeApp(AppStatus);

    #[async_trait::async_trait]
    impl AppRuntimeSource for RuntimeApp {
        async fn load(&self, app_id: &str) -> Result<Option<AppRuntimeSnapshot>, String> {
            Ok(Some(AppRuntimeSnapshot {
                app_id: app_id.into(),
                status: self.0,
                quota: AppQuota::default(),
                version: 1,
            }))
        }
    }

    async fn call(status: AppStatus) -> (StatusCode, String) {
        let validator: Arc<dyn TokenValidator> = Arc::new(AcceptToken);
        let guard = AppRuntimeGuard::new(
            AppRuntimeCache::with_source(
                Arc::new(RuntimeApp(status)),
                AppRuntimeCacheOptions::default(),
            ),
            AppAccessPolicy::Strict,
        );
        let app = Router::new()
            .route("/send", get(|| async { StatusCode::OK }))
            .route_layer(axum::middleware::from_fn(gateway_auth_middleware))
            .layer(Extension(validator))
            .layer(Extension(guard));
        let response = app
            .oneshot(
                Request::builder()
                    .uri("/send")
                    .header("authorization", "Bearer token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let status = response.status();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let reason = serde_json::from_slice::<serde_json::Value>(&body)
            .ok()
            .and_then(|body| body["reason"].as_str().map(str::to_owned))
            .unwrap_or_default();
        (status, reason)
    }

    /// 通过鉴权与应用闸门的请求按应用与路由组计 `api.calls`；被闸门拒绝的不计。
    #[tokio::test]
    async fn admitted_requests_are_counted_per_app_and_route_group() {
        let usage = UsageRecorder::unpublished("api-gateway-test");
        let app = |status| {
            let validator: Arc<dyn TokenValidator> = Arc::new(AcceptToken);
            let guard = AppRuntimeGuard::new(
                AppRuntimeCache::with_source(
                    Arc::new(RuntimeApp(status)),
                    AppRuntimeCacheOptions::default(),
                ),
                AppAccessPolicy::Strict,
            );
            let messages = Router::new()
                .route("/send", get(|| async { StatusCode::OK }))
                .route_layer(axum::middleware::from_fn(gateway_auth_middleware));
            Router::new()
                .nest("/api/v1/messages", messages)
                .layer(Extension(validator))
                .layer(Extension(guard))
                .layer(Extension(usage.clone()))
        };
        let request = || {
            Request::builder()
                .uri("/api/v1/messages/send")
                .header("authorization", "Bearer token")
                .body(Body::empty())
                .unwrap()
        };
        for _ in 0..2 {
            let response = app(AppStatus::Active).oneshot(request()).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
        }
        let response = app(AppStatus::Suspended)
            .oneshot(request())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::FORBIDDEN);

        let live = usage.live();
        assert_eq!(live.len(), 1);
        assert_eq!(
            (live[0].app.as_str(), live[0].meter, live[0].value),
            ("app-a", "api.calls", 2)
        );
        assert_eq!(live[0].dims, [("route_group", "messages")]);
    }

    /// 停用 / 删除中应用的请求答 403 `APP_UNAVAILABLE`，与 `/ws` 拒绝、踢线、摄入侧拒绝同一个码。
    #[tokio::test]
    async fn validated_access_token_cannot_call_http_api_after_app_suspension() {
        assert_eq!(call(AppStatus::Active).await.0, StatusCode::OK);
        for status in [AppStatus::Suspended, AppStatus::Deleting] {
            assert_eq!(
                call(status).await,
                (StatusCode::FORBIDDEN, "APP_UNAVAILABLE".to_string()),
                "{status:?}"
            );
        }
    }
}
