//! 查询侧 handler：只持读端口，不写库、不发事件。

pub mod app_admin;
pub mod app_projection;
pub mod catalog_selection;
pub mod connection_builds;
pub mod gateway_credentials;
pub mod hook_config;
pub mod service_directory;
pub mod version_watch;
