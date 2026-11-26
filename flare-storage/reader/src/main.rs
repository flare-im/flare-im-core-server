#[tokio::main]
async fn main() -> flare_server_core::error::Result<()> {
    flare_storage_reader::bootstrap::run().await
}
