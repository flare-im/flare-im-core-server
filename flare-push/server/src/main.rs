#[tokio::main]
async fn main() -> flare_im_server_runtime::error::Result<()> {
    flare_push_server::bootstrap::run().await
}
