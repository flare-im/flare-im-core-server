#[tokio::main]
async fn main() -> flare_im_server_runtime::error::Result<()> {
    flare_signaling_gateway::bootstrap::run().await
}
