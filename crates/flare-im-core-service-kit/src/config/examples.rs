//! 已提交配置示例的检查（各服务 `tests/config_examples.rs` 共用）。

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use flare_im_server_runtime::config::{ConfigArgs, ConfigError, ConfigTree};

use super::product::PRODUCT;

/// 仓库的 `config/` 目录（从任一 crate 的 `CARGO_MANIFEST_DIR` 向上找）。
pub fn repo_config_dir(manifest_dir: &str) -> PathBuf {
    Path::new(manifest_dir)
        .ancestors()
        .map(|p| p.join("config"))
        .find(|p| p.join("base.toml").is_file())
        .expect("config/base.toml above the crate")
}

/// `config/` 下的环境名（`environments/*.toml`）。
pub fn environments(config_dir: &Path) -> Vec<String> {
    let mut envs: Vec<String> = std::fs::read_dir(config_dir.join("environments"))
        .map(|entries| {
            entries
                .filter_map(|e| e.ok()?.path().file_stem()?.to_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();
    envs.sort();
    envs
}

/// 测试用变量表：配置文件里每个 `env:NAME` 引用和 `extra` 都填上占位值。
pub fn example_vars(config_dir: &Path, extra: &[&str]) -> BTreeMap<String, String> {
    let mut names: Vec<String> = extra.iter().map(|s| s.to_string()).collect();
    let mut stack = vec![config_dir.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(&dir).into_iter().flatten().flatten() {
            let path = entry.path();
            if path.is_dir() {
                stack.push(path);
            } else if path.extension().is_some_and(|x| x == "toml") {
                let text = std::fs::read_to_string(&path).unwrap_or_default();
                for part in text.split("\"env:").skip(1) {
                    if let Some(name) = part.split('"').next() {
                        names.push(name.to_string());
                    }
                }
            }
        }
    }
    names
        .into_iter()
        .map(|n| {
            let v = format!("example-{}", n.to_ascii_lowercase());
            (n, v)
        })
        .collect()
}

/// 在每个环境下加载 `config/` 并跑 `load`；返回每个失败环境的错误。
pub fn check_examples(
    config_dir: &Path,
    extra_vars: &[&str],
    load: impl Fn(&ConfigTree) -> Result<(), ConfigError>,
) -> Vec<String> {
    let vars = example_vars(config_dir, extra_vars);
    let mut envs = environments(config_dir);
    if !envs.iter().any(|e| e == "development") {
        envs.push("development".into());
    }
    let mut failures = Vec::new();
    for env in envs {
        let args = ConfigArgs {
            config: vec![config_dir.to_path_buf()],
            env: Some(env.clone()),
            ..ConfigArgs::default()
        };
        let result =
            ConfigTree::from_sources(&PRODUCT, &args, vars.clone()).and_then(|tree| load(&tree));
        if let Err(e) = result {
            failures.push(format!("environment {env}: {e}"));
        }
    }
    failures
}
