//! 服务进程的配置入口：取参数 → 加载配置树 → `<Svc>Config::load` → 处理 `--check-config` /
//! `--print-config` → 按 `observability` 初始化日志。

use flare_im_server_runtime::config::{
    ConfigArgs, ConfigError, ConfigTree, Flow, handle_config_flags,
};

use super::product::PRODUCT;
use crate::tracing::TracingGuard;

/// 加载完成的启动上下文；`tracing` 要持有到进程退出。
pub struct Startup<C> {
    pub tree: ConfigTree,
    pub config: C,
    /// 配置参数之外的命令行参数（含 argv[0]）。
    pub args: Vec<String>,
    pub tracing: TracingGuard,
}

/// 配置错误在日志初始化之前发生：写 stderr，退出码 2。开关处理完退出码 0。
pub fn start<C>(load: impl FnOnce(&ConfigTree) -> Result<C, ConfigError>) -> Startup<C> {
    match try_start(std::env::args(), load) {
        Ok(Some(startup)) => startup,
        Ok(None) => std::process::exit(0),
        Err(message) => {
            eprintln!("{message}");
            std::process::exit(2);
        }
    }
}

fn try_start<C>(
    argv: impl IntoIterator<Item = String>,
    load: impl FnOnce(&ConfigTree) -> Result<C, ConfigError>,
) -> Result<Option<Startup<C>>, String> {
    let (config_args, args) = ConfigArgs::extract(argv).map_err(|e| e.to_string())?;
    let tree = ConfigTree::load(&PRODUCT, &config_args).map_err(|e| e.to_string())?;
    let config = load(&tree).map_err(|e| e.to_string())?;
    if handle_config_flags(&tree) == Flow::Exit {
        return Ok(None);
    }
    let tracing =
        crate::tracing::init_tracing(&tree.runtime().observability).map_err(|e| e.to_string())?;
    tracing::info!("{}", tree.summary());
    Ok(Some(Startup {
        tree,
        config,
        args,
        tracing,
    }))
}
