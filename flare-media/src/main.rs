fn main() -> flare_im_server_runtime::error::Result<()> {
    use flare_media::infrastructure::adapters::image_variant;
    if std::env::args_os().nth(1).as_deref() == Some(std::ffi::OsStr::new(image_variant::CHILD_ARG))
    {
        image_variant::run_child();
    }
    serve()
}

#[tokio::main]
async fn serve() -> flare_im_server_runtime::error::Result<()> {
    flare_media::bootstrap::run().await
}
