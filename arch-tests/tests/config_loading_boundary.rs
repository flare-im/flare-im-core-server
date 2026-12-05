//! 服务端配置加载（规范 D21–D23）：每个服务进程经 `flare_im_core_service_kit::config::start` 加载
//! 配置树、初始化日志；每个服务有自己的配置文件与示例检查；已提交的配置是六段形状、不含插值与密钥字面量。
//! 类型检查与未知键由配置 crate 与各服务的 `tests/config_examples.rs` 负责，这里只守结构。
use std::fs;
use std::path::{Path, PathBuf};

/// (crate 目录, crate 名, 段键)。
const SERVICES: &[(&str, &str, &str)] = &[
    ("flare-api-gateway", "flare-api-gateway", "api_gateway"),
    (
        "flare-admin-gateway",
        "flare-admin-gateway",
        "admin_gateway",
    ),
    (
        "flare-signaling/gateway",
        "flare-signaling-gateway",
        "signaling_gateway",
    ),
    (
        "flare-signaling/online",
        "flare-signaling-online",
        "signaling_online",
    ),
    (
        "flare-signaling/route",
        "flare-signaling-route",
        "signaling_route",
    ),
    ("flare-push/proxy", "flare-push-proxy", "push_proxy"),
    ("flare-push/server", "flare-push-server", "push_server"),
    ("flare-push/worker", "flare-push-worker", "push_worker"),
    (
        "flare-storage/writer",
        "flare-storage-writer",
        "storage_writer",
    ),
    (
        "flare-storage/reader",
        "flare-storage-reader",
        "storage_reader",
    ),
    ("flare-conversation", "flare-conversation", "conversation"),
    (
        "flare-sync-orchestrator",
        "flare-sync-orchestrator",
        "sync_orchestrator",
    ),
    (
        "flare-message-ingest",
        "flare-message-ingest",
        "message_ingest",
    ),
    ("flare-orchestrator", "flare-orchestrator", "orchestrator"),
    ("flare-capability", "flare-capability", "capability"),
    ("flare-media", "flare-media", "media"),
];

#[test]
fn every_service_loads_through_the_kit_startup_and_checks_its_examples() {
    let root = workspace_root();
    let mut violations = Vec::new();
    for (dir, krate, key) in SERVICES {
        let bootstrap =
            fs::read_to_string(root.join(dir).join("src/bootstrap/mod.rs")).unwrap_or_default();
        if !bootstrap.contains("config::start(") {
            violations.push(format!("{dir}: bootstrap::run must call config::start"));
        }
        if !root.join(dir).join("tests/config_examples.rs").is_file() {
            violations.push(format!("{dir}: missing tests/config_examples.rs"));
        }
        let file = root.join("config/services").join(format!("{krate}.toml"));
        let text = fs::read_to_string(&file).unwrap_or_default();
        if !text.contains(&format!("[services.{key}")) {
            violations.push(format!("{}: must declare [services.{key}]", file.display()));
        }
    }
    let listed = fs::read_dir(root.join("config/services"))
        .expect("config/services")
        .count();
    if listed != SERVICES.len() {
        violations.push(format!(
            "config/services has {listed} files, the Core catalog has {}",
            SERVICES.len()
        ));
    }
    assert!(violations.is_empty(), "{}", violations.join("\n"));
}

#[test]
fn committed_config_has_environment_files_and_no_placeholders_or_literal_credentials() {
    let root = workspace_root();
    for env in ["development", "staging", "production"] {
        assert!(
            root.join("config/environments")
                .join(format!("{env}.toml"))
                .is_file(),
            "config/environments/{env}.toml must exist"
        );
    }
    let mut violations = Vec::new();
    for file in toml_files_under(&root.join("config")) {
        let name = file.display().to_string();
        if name.contains("/environments/") && name.ends_with(".example.toml") {
            violations.push(format!(
                "{name}: environment files are real files, not examples"
            ));
        }
        let text = fs::read_to_string(&file).expect("read config");
        for (n, line) in text.lines().enumerate() {
            let code = line.split('#').next().unwrap_or_default();
            if code.contains("${") {
                violations.push(format!("{name}:{}: `${{}}` interpolation is gone", n + 1));
            }
            // 含口令的连接串只能是 env:/file: 引用（security §4）。
            if code.contains("://") && code.contains('@') {
                violations.push(format!("{name}:{}: credentials in a URL literal", n + 1));
            }
        }
    }
    assert!(violations.is_empty(), "{}", violations.join("\n"));
}

#[test]
fn local_overrides_stay_out_of_git() {
    let ignore = fs::read_to_string(workspace_root().join(".gitignore")).expect(".gitignore");
    assert!(ignore.lines().any(|l| l.trim() == "config/overrides/"));
}

fn toml_files_under(dir: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    let mut stack = vec![dir.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in fs::read_dir(&dir).into_iter().flatten().flatten() {
            let path = entry.path();
            if path.is_dir() && !path.ends_with("overrides") {
                stack.push(path);
            } else if path.extension().is_some_and(|x| x == "toml") {
                out.push(path);
            }
        }
    }
    out
}

fn workspace_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("workspace root")
        .to_path_buf()
}
