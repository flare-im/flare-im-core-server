use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};

/// Core 进程读的变量一律 `FLARE_CORE_*`（naming.md §5）；只有这些第三方通用名例外。
const THIRD_PARTY_ENV: &[&str] = &[
    "HOSTNAME",
    "OTEL_EXPORTER_OTLP_ENDPOINT",
    "OTEL_SERVICE_NAME",
];
/// 单容器清单可透传给子进程、但 Core 自己不读的系统变量。
const SUPERVISE_SYSTEM_ENV: &[&str] = &[
    "PATH",
    "HOME",
    "TZ",
    "RUST_LOG",
    "RUST_BACKTRACE",
    "SSL_CERT_FILE",
    "AWS_CA_BUNDLE",
    "NO_PROXY",
    "no_proxy",
];

fn core_env_name_allowed(key: &str) -> bool {
    key.starts_with("FLARE_CORE_") || THIRD_PARTY_ENV.contains(&key)
}

fn registry() -> BTreeSet<String> {
    let source = fs::read_to_string(
        workspace_root().join("crates/flare-im-core-service-kit/src/env_registry.rs"),
    )
    .expect("read env registry");
    registered_keys(&source)
}

#[test]
fn production_env_vars_are_registered() {
    let root = workspace_root();
    let registered = registry();

    let sources = rust_sources(&root);
    let test_modules = test_module_files(&sources);
    let mut violations = Vec::new();
    for file in sources {
        let relative = file.strip_prefix(&root).unwrap_or(&file);
        if should_skip(relative)
            || is_cargo_integration_test(&root, &file)
            || is_test_module_file(&test_modules, &file)
        {
            continue;
        }

        let content = fs::read_to_string(&file).expect("read rust source");
        let production_content = strip_inline_test_modules(&content);
        for key in env_var_literals(&production_content) {
            violations.extend(
                env_name_violation(&registered, &key)
                    .map(|why| format!("{} reads env var `{key}`: {why}", relative.display())),
            );
        }
    }

    assert!(
        violations.is_empty(),
        "production env vars must be FLARE_CORE_* and listed in flare-im-core-service-kit::env_registry:\n{}",
        violations.join("\n")
    );
}

#[test]
fn registry_keys_use_the_core_prefix() {
    let off_prefix: Vec<_> = registry()
        .into_iter()
        .filter(|key| !core_env_name_allowed(key))
        .collect();
    assert!(
        off_prefix.is_empty(),
        "env_registry keys outside FLARE_CORE_*: {off_prefix:?}"
    );
}

/// `release/supervise-core.toml` 透传、要求或注入的每个变量都登记在 env_registry，前缀都能对上
/// 至少一个登记的变量；`forbidden_env` 只列不许进 Core 的外区名字，不在此列。
#[test]
fn supervise_manifest_matches_the_registry() {
    let manifest = fs::read_to_string(workspace_root().join("release/supervise-core.toml"))
        .expect("read supervise-core.toml");
    let violations = supervise_violations(&registry(), &manifest);
    assert!(
        violations.is_empty(),
        "release/supervise-core.toml:\n{}",
        violations.join("\n")
    );
}

fn env_name_violation(registered: &BTreeSet<String>, key: &str) -> Option<&'static str> {
    if !core_env_name_allowed(key) {
        Some("not under FLARE_CORE_")
    } else if !registered.contains(key) {
        Some("not in env_registry")
    } else {
        None
    }
}

fn supervise_violations(registered: &BTreeSet<String>, manifest: &str) -> Vec<String> {
    let mut violations = Vec::new();
    let mut in_forbidden = false;
    let mut in_prefixes = false;
    for line in manifest.lines() {
        let code = line.split('#').next().unwrap_or("").trim();
        if code.is_empty() {
            continue;
        }
        if let Some((key, _)) = code.split_once('=') {
            let key = key.trim();
            in_forbidden = key == "forbidden_env";
            in_prefixes = key.ends_with("_prefixes");
            // `[services.environment]` 一类表里的裸键就是注入给子进程的变量。
            if is_env_key(key) && key.contains('_') {
                violations
                    .extend(env_name_violation(registered, key).map(|why| format!("{key}: {why}")));
            }
        }
        if !in_forbidden {
            for name in quoted(code) {
                if SUPERVISE_SYSTEM_ENV.contains(&name.as_str()) {
                    continue;
                }
                if in_prefixes {
                    if !name.starts_with("FLARE_CORE_")
                        || !registered.iter().any(|key| key.starts_with(&name))
                    {
                        violations.push(format!(
                            "prefix {name}: matches no FLARE_CORE_* registered key"
                        ));
                    }
                } else if is_env_key(&name) && name.contains('_') {
                    violations.extend(
                        env_name_violation(registered, &name).map(|why| format!("{name}: {why}")),
                    );
                }
            }
        }
        if code.ends_with(']') {
            in_forbidden = false;
            in_prefixes = false;
        }
    }
    violations
}

fn quoted(code: &str) -> Vec<String> {
    code.split('"')
        .skip(1)
        .step_by(2)
        .map(str::to_string)
        .collect()
}

/// 表里 `env("KEY", Owner, Purpose)` 登记的变量名。
fn registered_keys(source: &str) -> BTreeSet<String> {
    source
        .split("env(\"")
        .skip(1)
        .filter_map(|rest| rest.split_once('"').map(|(key, _)| key))
        .filter(|key| is_env_key(key))
        .map(str::to_string)
        .collect()
}

/// 生产代码读取的变量名：作为首个参数交给 `env::var` / `env::var_os`、名字里带 `env` 的读取
/// 函数（`env_u64`、`parse_bool_env`、`optional_env`…）或分层配置的 `resolve_*`，以及
/// `const *_ENV: &str = "…"` 声明的名字。
fn env_var_literals(source: &str) -> BTreeSet<String> {
    let mut keys = BTreeSet::new();
    let mut rest = source;
    while let Some(start) = rest.find('"') {
        let before = &rest[..start];
        let after = &rest[start + 1..];
        let Some(end) = after.find('"') else {
            break;
        };
        let literal = &after[..end];
        if is_env_key(literal) && literal.contains('_') && names_an_env_var(before) {
            keys.insert(literal.to_string());
        }
        rest = &after[end + 1..];
    }
    keys
}

fn names_an_env_var(before: &str) -> bool {
    let before = before.trim_end();
    if let Some(head) = before.strip_suffix('(') {
        let callee = head
            .trim_end()
            .rsplit(|ch: char| !(ch.is_ascii_alphanumeric() || ch == '_'))
            .next()
            .unwrap_or("");
        return callee.contains("env")
            || matches!(callee, "var" | "var_os")
            || callee.starts_with("resolve_");
    }
    if let Some(head) = before.strip_suffix('=') {
        let decl = head
            .trim_end()
            .strip_suffix("&str")
            .unwrap_or("")
            .trim_end();
        let Some(decl) = decl.strip_suffix(':') else {
            return false;
        };
        let name = decl.trim_end().rsplit(' ').next().unwrap_or("");
        return name == "ENV" || name.ends_with("_ENV") || name.starts_with("ENV_");
    }
    false
}

fn is_env_key(candidate: &str) -> bool {
    !candidate.is_empty()
        && candidate
            .chars()
            .all(|ch| ch.is_ascii_uppercase() || ch.is_ascii_digit() || ch == '_')
}

fn should_skip(relative: &Path) -> bool {
    let first = relative
        .components()
        .next()
        .and_then(|component| component.as_os_str().to_str());
    matches!(first, Some("arch-tests" | "examples" | "target"))
}

/// Cargo 集成测试（`<crate>/tests/` 下的文件）只编进测试目标，不是生产代码，与内联的
/// `#[cfg(test)]` 模块同样豁免。
fn is_cargo_integration_test(root: &Path, file: &Path) -> bool {
    file.ancestors()
        .skip(1)
        .take_while(|dir| dir.starts_with(root) && *dir != root)
        .any(|dir| {
            dir.file_name().is_some_and(|name| name == "tests")
                && dir
                    .parent()
                    .is_some_and(|crate_dir| crate_dir.join("Cargo.toml").is_file())
        })
}

/// 所有源文件里以 `#[cfg(test)]` 声明的文件模块（`#[cfg(test)] mod x;`，可带
/// `#[path = "..."]`）解析出的文件路径。它们与内联的测试模块一样是测试代码。
fn test_module_files(sources: &[PathBuf]) -> BTreeSet<PathBuf> {
    let mut modules = BTreeSet::new();
    for file in sources {
        let Ok(content) = fs::read_to_string(file) else {
            continue;
        };
        modules.extend(declared_test_modules(file, &content));
    }
    modules
}

/// 文件本身是测试模块，或位于测试模块的子模块目录下（`x.rs` 的 `x/`、`x/mod.rs` 所在目录）。
fn is_test_module_file(test_modules: &BTreeSet<PathBuf>, file: &Path) -> bool {
    test_modules.iter().any(|module| {
        if file == module {
            return true;
        }
        let module_dir = if module.file_name().is_some_and(|name| name == "mod.rs") {
            module.parent().map(Path::to_path_buf)
        } else {
            Some(module.with_extension(""))
        };
        module_dir.is_some_and(|dir| file.starts_with(dir))
    })
}

/// 解析一个源文件里 `#[cfg(test)]`（其后可隔若干属性行）声明的 `mod x;`，按 Rust 的模块文件
/// 规则给出文件路径：有 `#[path]` 时相对本文件所在目录；否则 `lib.rs`、`main.rs`、`mod.rs`
/// 里的子模块在同目录，其余文件 `a/b.rs` 的子模块在 `a/b/` 下，取 `x.rs` 或 `x/mod.rs` 中存在的那个。
fn declared_test_modules(file: &Path, content: &str) -> Vec<PathBuf> {
    let Some(dir) = file.parent() else {
        return Vec::new();
    };
    let is_mod_rs = file
        .file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| matches!(name, "lib.rs" | "main.rs" | "mod.rs"));
    let module_dir = if is_mod_rs {
        dir.to_path_buf()
    } else {
        file.with_extension("")
    };

    let mut modules = Vec::new();
    let mut pending_test_cfg = false;
    let mut path_attr: Option<String> = None;
    for line in content.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with("#[cfg(test)]") {
            pending_test_cfg = true;
            path_attr = None;
            continue;
        }
        if pending_test_cfg && trimmed.starts_with("#[") {
            if let Some(rest) = trimmed.strip_prefix("#[path") {
                path_attr = rest.split('"').nth(1).map(str::to_string);
            }
            continue;
        }
        if pending_test_cfg
            && let Some(name) = trimmed
                .strip_prefix("pub mod ")
                .or_else(|| trimmed.strip_prefix("mod "))
                .and_then(|rest| rest.strip_suffix(';'))
        {
            let name = name.trim();
            match path_attr.take() {
                Some(path) => modules.push(dir.join(path)),
                None => {
                    let flat = module_dir.join(format!("{name}.rs"));
                    let nested = module_dir.join(name).join("mod.rs");
                    modules.push(if nested.is_file() && !flat.is_file() {
                        nested
                    } else {
                        flat
                    });
                }
            }
        }
        pending_test_cfg = false;
        path_attr = None;
    }
    modules
}

fn strip_inline_test_modules(content: &str) -> String {
    let mut output = String::new();
    let mut pending_test_cfg = false;
    let mut skipping_test_module = false;
    let mut brace_depth = 0isize;

    for line in content.lines() {
        let trimmed = line.trim_start();

        if skipping_test_module {
            brace_depth += brace_delta(line);
            if brace_depth <= 0 {
                skipping_test_module = false;
            }
            continue;
        }

        if trimmed.starts_with("#[cfg(test)]") {
            pending_test_cfg = true;
            continue;
        }

        // 只认 `mod tests` 会漏掉任何自定义命名的测试模块（本仓常按内容命名，
        // 例如 `mod quic_port_probe_tests`），于是测试代码被当成生产代码报违规。
        // 判据应是「带 #[cfg(test)] 的任意 mod」——模块叫什么与它是不是测试无关。
        if pending_test_cfg && (trimmed.starts_with("mod ") || trimmed.starts_with("pub mod ")) {
            skipping_test_module = true;
            brace_depth = brace_delta(line);
            if brace_depth <= 0 {
                brace_depth = 1;
            }
            pending_test_cfg = false;
            continue;
        }

        pending_test_cfg = false;
        output.push_str(line);
        output.push('\n');
    }

    output
}

fn brace_delta(line: &str) -> isize {
    line.chars().filter(|ch| *ch == '{').count() as isize
        - line.chars().filter(|ch| *ch == '}').count() as isize
}

fn rust_sources(root: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    collect_rust_sources(root, &mut files);
    files
}

fn collect_rust_sources(dir: &Path, files: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir).expect("read source directory") {
        let entry = entry.expect("read source entry");
        let path = entry.path();
        let name = entry.file_name();
        let name = name.to_string_lossy();

        if path.is_dir() {
            if matches!(name.as_ref(), "target" | ".git") {
                continue;
            }
            collect_rust_sources(&path, files);
        } else if path.extension().is_some_and(|ext| ext == "rs") {
            files.push(path);
        }
    }
}

fn workspace_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("workspace root")
        .to_path_buf()
}

#[test]
fn file_test_modules_and_integration_tests_are_not_production_code() {
    let root = workspace_root();

    let main = root.join("tools/example/src/main.rs");
    assert_eq!(
        declared_test_modules(&main, "#[cfg(test)]\nmod tests;\n"),
        vec![root.join("tools/example/src/tests.rs")]
    );
    let router = root.join("flare-api-gateway/src/interface/http/router.rs");
    assert_eq!(
        declared_test_modules(
            &router,
            "#[cfg(test)]\n#[path = \"router_media_tests.rs\"]\nmod media_tests;\n"
        ),
        vec![root.join("flare-api-gateway/src/interface/http/router_media_tests.rs")]
    );
    let handler = root.join("svc/src/handler.rs");
    assert_eq!(
        declared_test_modules(&handler, "#[cfg(test)]\nmod helpers;\n"),
        vec![root.join("svc/src/handler/helpers.rs")]
    );
    // 不带 `#[cfg(test)]` 的文件模块与内联的测试模块不算。
    assert!(declared_test_modules(&main, "mod config;\n#[cfg(test)]\nmod tests {\n}\n").is_empty());

    let modules = BTreeSet::from([root.join("svc/src/handler/helpers.rs")]);
    assert!(is_test_module_file(
        &modules,
        &root.join("svc/src/handler/helpers.rs")
    ));
    assert!(is_test_module_file(
        &modules,
        &root.join("svc/src/handler/helpers/fixtures.rs")
    ));
    assert!(!is_test_module_file(
        &modules,
        &root.join("svc/src/handler.rs")
    ));

    assert!(is_cargo_integration_test(
        &root,
        &root.join("tools/flare-supervise/tests/process_lifecycle.rs")
    ));
    assert!(!is_cargo_integration_test(
        &root,
        &root.join("tools/flare-supervise/src/main.rs")
    ));
    // 名为 tests 但旁边没有 Cargo.toml 的目录不是集成测试目录。
    assert!(!is_cargo_integration_test(
        &root,
        &root.join("flare-api-gateway/src/tests/fixtures.rs")
    ));
}

/// 反向验证：扫描器认得出未登记、未加前缀的读取与清单条目，也不把错误码等字符串当变量。
#[test]
fn scanner_flags_unprefixed_or_unregistered_names() {
    let source = r#"
        let a = std::env::var("PUSH_WORKER_X");
        let b = env_u64(
            "FLARE_CORE_UNLISTED",
        );
        let c = settings.resolve_bool("FLARE_CORE_LISTED", "a.b");
        const PORT_ENV: &str = "GRPC_PORT";
        let d = ErrorBuilder::new(code, "MESSAGE_NOT_FOUND");
        let e = format!("FLARE_CORE_{prefix}_HOST");
    "#;
    assert_eq!(
        env_var_literals(source),
        BTreeSet::from(
            [
                "PUSH_WORKER_X",
                "FLARE_CORE_UNLISTED",
                "FLARE_CORE_LISTED",
                "GRPC_PORT"
            ]
            .map(String::from)
        )
    );
    let registered = BTreeSet::from(["FLARE_CORE_LISTED".to_string()]);
    assert_eq!(
        env_name_violation(&registered, "PUSH_WORKER_X"),
        Some("not under FLARE_CORE_")
    );
    assert_eq!(
        env_name_violation(&registered, "FLARE_CORE_UNLISTED"),
        Some("not in env_registry")
    );
    assert_eq!(env_name_violation(&registered, "FLARE_CORE_LISTED"), None);
    assert!(core_env_name_allowed("HOSTNAME"));

    let manifest = r#"
shared_env = ["PATH", "FLARE_CORE_LISTED", "REDIS_URL"]
forbidden_env = [
  "FLARE_CONSOLE_SIGNING_KEY",
]
[[services]]
name = "svc"
inherit_env_prefixes = ["FLARE_CORE_LIST", "STORAGE_"]
[services.environment]
FLARE_CORE_UNLISTED = "1"
"#;
    assert_eq!(
        supervise_violations(&registered, manifest),
        vec![
            "REDIS_URL: not under FLARE_CORE_".to_string(),
            "prefix STORAGE_: matches no FLARE_CORE_* registered key".to_string(),
            "FLARE_CORE_UNLISTED: not in env_registry".to_string(),
        ]
    );
}
