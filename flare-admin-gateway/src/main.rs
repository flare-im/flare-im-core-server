#[tokio::main]
async fn main() -> flare_im_server_runtime::error::Result<()> {
    flare_admin_gateway::bootstrap::run().await
}
