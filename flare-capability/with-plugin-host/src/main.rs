use flare_capability::bootstrap::ApplicationBootstrap;
use flare_im_server_runtime::error::Result;

#[tokio::main]
async fn main() -> Result<()> {
    ApplicationBootstrap::run_from_env_with(flare_capability_with_plugin_host::extensions()).await
}
