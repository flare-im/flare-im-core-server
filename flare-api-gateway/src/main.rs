#[tokio::main]
async fn main() -> flare_server_core::error::Result<()> {
    flare_api_gateway::bootstrap::run().await
}
