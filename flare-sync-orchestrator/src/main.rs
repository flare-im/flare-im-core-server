#[tokio::main]
async fn main() -> flare_im_server_runtime::error::Result<()> {
    flare_sync_orchestrator::bootstrap::run().await
}
