#[tokio::main]
async fn main() -> flare_im_server_runtime::error::Result<()> {
    flare_conversation::bootstrap::run().await
}
