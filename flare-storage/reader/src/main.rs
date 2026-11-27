#[tokio::main]
async fn main() -> flare_im_server_runtime::error::Result<()> {
    flare_storage_reader::bootstrap::run().await
}
