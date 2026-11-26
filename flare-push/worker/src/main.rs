#[tokio::main]
async fn main() -> flare_server_core::error::Result<()> {
    flare_push_worker::bootstrap::run().await
}
