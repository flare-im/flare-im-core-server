#[tokio::main]
async fn main() -> flare_server_core::error::Result<()> {
    flare_sync_orchestrator::bootstrap::run().await
}
