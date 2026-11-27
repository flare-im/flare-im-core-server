#[tokio::main]
async fn main() -> flare_im_server_runtime::error::Result<()> {
    flare_push_proxy::bootstrap::run().await
}
