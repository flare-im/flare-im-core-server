#[tokio::main]
async fn main() -> flare_server_core::error::Result<()> {
    flare_admin_gateway::bootstrap::run().await
}
