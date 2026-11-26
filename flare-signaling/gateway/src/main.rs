#[tokio::main]
async fn main() -> flare_server_core::error::Result<()> {
    flare_signaling_gateway::bootstrap::run().await
}
