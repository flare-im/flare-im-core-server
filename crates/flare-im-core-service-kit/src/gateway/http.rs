//! Shared startup and drain behavior for the Core HTTP gateways.

use std::{io, net::SocketAddr, sync::Arc, time::Duration};

use tokio::{net::TcpListener, sync::oneshot};

use crate::health::{Readiness, readyz_router};

const DRAIN_GRACE: Duration = Duration::from_secs(2);

pub async fn serve_http(
    listener: TcpListener,
    app: axum::Router,
    readiness: Arc<Readiness>,
    shutdown: oneshot::Receiver<()>,
) -> io::Result<()> {
    let app = app.merge(readyz_router(readiness.clone()));
    readiness.mark_ready();
    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(async move {
        let _ = shutdown.await;
        readiness.mark_draining();
        tokio::time::sleep(DRAIN_GRACE).await;
    })
    .await
}
