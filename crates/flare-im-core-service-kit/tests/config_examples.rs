//! 已提交的 `config/` 在每个环境下通过形状检查，`product` 段能解析。

use flare_im_core_service_kit::config::CoreProduct;
use flare_im_core_service_kit::config::examples::{check_examples, repo_config_dir};

#[test]
fn committed_config_passes_shape_and_product_checks() {
    let dir = repo_config_dir(env!("CARGO_MANIFEST_DIR"));
    let failures = check_examples(&dir, &[], |tree| CoreProduct::load(tree).map(|_| ()));
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
