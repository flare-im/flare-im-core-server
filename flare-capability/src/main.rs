#[tokio::main]
async fn main() -> flare_server_core::error::Result<()> {
    flare_capability::bootstrap::run().await
}
