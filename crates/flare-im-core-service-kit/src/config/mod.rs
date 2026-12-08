//! Core 的配置：服务目录 [`PRODUCT`]、`product` 段、启动入口 [`start`] 与解析后的连接参数类型。
//!
//! 配置树的加载、来源与检查在 `flare_im_server_runtime::config`；每个服务的私有段与
//! `<Svc>Config::load(&ConfigTree)` 在服务自己的 `bootstrap/config.rs`。

pub use flare_im_server_runtime::auth::{
    AuthProviderConfig, TrustedIssuerConfig as TrustedTokenIssuerConfig,
};

pub mod examples;
mod product;
mod startup;
mod types;

pub use flare_im_server_runtime::config::{ConfigError, ConfigTree, ServiceSection, Validate};
pub use product::*;
pub use startup::{Startup, start};
pub use types::*;
