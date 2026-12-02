//! 缺应用时不得兜底成应用 `"0"`（W11-T）。
//!
//! 应用 `"0"` 是单应用私有化部署里的正常应用，只能被显式声明。缺应用却按 `"0"` 处理会把消息、
//! 事件与会话写进（或读出）应用 0 的数据：单聊会话 ID 不含应用，同一 user_id 对在两个应用里得到
//! 同一个会话 ID；生产方盖上 `"0"` 还让消费者的死信分支永远走不到（W10-A 复审）。
//!
//! 这里扫描 Core 工作区的生产代码（去掉内联测试模块、`tests/`、`benches/`、顶层示例客户端），
//! 找出一条语句里同时出现「应用」与「`"0"` 兜底」的写法：`unwrap_or("0")`、
//! `unwrap_or_else(|| "0".to_string())`、`with_app_id("0")`、`DEFAULT_APP_ID` 兜底、
//! serde 的应用默认值，以及 `normalize_app_id(... unwrap_or_default())` 这种借归一化把空串
//! 变成 `"0"` 的写法。`ALLOWED` 是尚未处理、各有理由的存量（按文件精确计数）：新增一处、或修掉
//! 一处而不更新清单都会失败，清单只能缩小。缺应用应当报错或进死信，见
//! `flare_im_core_contracts::app::normalize_optional_app_id`。

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

/// 存量：(文件, 处数, 理由)。新代码不得加入；修掉后把对应行删掉或调小。
const ALLOWED: &[(&str, usize, &str)] = &[
    (
        "crates/flare-im-core-contracts/src/app.rs",
        1,
        "定义显式应用 0 的常量（normalize_app_id 的别名目标），不是兜底本身",
    ),
    (
        "crates/flare-im-core-service-kit/src/gateway_auth.rs",
        1,
        "宽松策略下未绑定应用的连接按部署默认应用 0 查准入（单应用私有化的旧令牌不带应用），严格策略已拒绝；改为一律拒绝属部署级默认应用的取舍（第 36 条），待用户决定",
    ),
    (
        "flare-push/server/src/bootstrap/config.rs",
        1,
        "推送服务的部署级默认应用配置项（FLARE_CORE_PUSH_SERVER_DEFAULT_APP_ID 未设时为 0，单应用私有化默认），去留属第 36 条，待用户决定",
    ),
    (
        "flare-signaling/gateway/src/application/handlers/command/auth_handler.rs",
        1,
        "令牌不带应用时的部署级默认应用（FLARE_CORE_ACCESS_GATEWAY_DEFAULT_APP_ID 未设时为 0，单应用私有化默认）；改为拒绝会让不带应用的令牌都登录失败，属第 36 条，待用户决定",
    ),
    (
        "flare-signaling/gateway/src/bootstrap/config.rs",
        1,
        "网关的部署级默认应用配置项（未设时为 0，单应用私有化默认），属第 36 条，待用户决定",
    ),
    (
        "flare-signaling/gateway/src/domain/mod.rs",
        1,
        "网关部署级默认应用常量（上两项的取值），属第 36 条，待用户决定",
    ),
    (
        "flare-signaling/route/src/bootstrap/wire.rs",
        1,
        "路由服务的部署级默认应用配置项（未设时为 0，单应用私有化默认），属第 36 条，待用户决定",
    ),
    (
        "tools/flare-dlq-replay/src/main.rs",
        1,
        "运维重放工具的环境变量默认值，由操作者显式指定",
    ),
];

/// W11-T 改成缺应用即报错或进死信的文件：必须保持零兜底，也不得进入 `ALLOWED`。
/// （W11-T 也改过的 `crates/flare-im-core-ack/src/ack/archiver.rs` 从不在模块树里，已删除。）
const FIXED_BY_W11_T: &[&str] = &[
    "crates/flare-im-core-message-pipeline/src/hook/builder.rs",
    "crates/flare-im-core-message-pipeline/src/hook/execution_service.rs",
    "crates/flare-im-core-message-pipeline/src/messaging/push_repository.rs",
    "flare-conversation/src/infrastructure/mapping.rs",
    "flare-message-ingest/src/application/handlers/command/message_ingest.rs",
    "flare-message-ingest/src/application/handlers/command/wal_replay.rs",
    "flare-orchestrator/src/application/handlers/command/event.rs",
    "flare-orchestrator/src/domain/ports/user_sync_compensation.rs",
    "flare-orchestrator/src/infrastructure/adapters/user_sync_index_redis.rs",
    "flare-orchestrator/src/interface/consumer/storage_consumer.rs",
    "flare-storage/writer/src/infrastructure/mapping/proto.rs",
    // W11-T 修复时还是 message_idempotency_repository.rs，后重构为幂等台账：
    // 替代文件延续同一份修复承诺（2026-11-24 扫描确认无回退模式后换入）。
    "flare-storage/writer/src/domain/write_repo/idempotency_ledger_retention.rs",
    "flare-storage/writer/src/application/handlers/command/message_persistence.rs",
    "flare-storage/writer/src/infrastructure/adapters/message_cache_redis.rs",
    "flare-storage/writer/src/interface/consumer/message_consumer.rs",
    "flare-storage/writer/src/interface/consumer/operation_consumer.rs",
    "flare-sync-orchestrator/src/application/handlers/command.rs",
    "flare-sync-orchestrator/src/infrastructure/adapters/sync_grpc.rs",
];

/// W12-T 改成缺应用即报错的文件：必须保持零兜底，也不得进入 `ALLOWED`。
const FIXED_BY_W12_T: &[&str] = &[
    "crates/flare-im-core-hooks/src/hooks/selector.rs",
    "crates/flare-im-core-message-pipeline/src/extension/orchestrator.rs",
    "crates/flare-im-core-message-pipeline/src/extension/routing.rs",
    "flare-conversation/src/application/handlers/command/lifecycle.rs",
    "flare-media/src/interface/grpc/media_handler.rs",
    "flare-orchestrator/src/application/commands/message_action_commands.rs",
    "flare-signaling/gateway/src/application/handlers/command/push_domain_service.rs",
    "flare-signaling/gateway/src/application/handlers/query/sync_service.rs",
    "flare-storage/reader/src/infrastructure/postgres_read.rs",
];

/// W13-D 改成缺应用即报错的 Capability 调度文件（调度请求体、调度日志字段）：
/// 必须保持零兜底，也不得进入 `ALLOWED`。
const FIXED_BY_W13_D: &[&str] = &[
    "flare-capability/src/application/handlers/command/capability_dispatch.rs",
    "flare-capability/src/application/handlers/command/remote_dispatch.rs",
    "flare-capability/src/interface/grpc/capability/service.rs",
];

/// 兜底写法（已去掉空白）。语句里同时提到应用才算。
const FALLBACKS: &[&str] = &[
    r#"unwrap_or("0")"#,
    r#"||"0".to_string()"#,
    r#"||"0".to_owned()"#,
    r#"||"0".into()"#,
    r#"||String::from("0")"#,
    r#"|_|"0".to_string()"#,
    r#"|_|"0".into()"#,
    r#"with_app_id("0")"#,
    r#"Some("0")"#,
    r#"app_id:"0".to_string()"#,
    r#"DEFAULT_APP_ID:&str="0""#,
    "unwrap_or(DEFAULT_APP_ID)",
    "||DEFAULT_APP_ID.to_string()",
    "||DEFAULT_APP_ID.to_owned()",
    "||DEFAULT_APP_ID.into()",
    r#"default="default_app_id""#,
];

/// 借归一化把空应用变成 "0"：语句里有 `normalize_app_id(` 时才算。
const IMPLICIT_FALLBACKS: &[&str] = &["unwrap_or_default()", r#"unwrap_or("")"#];

/// 顶层目录里不是服务端生产代码的部分。
const SKIPPED_TOP_LEVEL: &[&str] = &["arch-tests", "examples"];

#[test]
fn production_code_never_defaults_a_missing_app_to_zero() {
    let root = workspace_root();
    let found = app_fallbacks(&root);
    let mut violations = Vec::new();

    for (file, sites) in &found {
        match ALLOWED.iter().find(|(allowed, _, _)| allowed == file) {
            None => violations.push(format!(
                "{file}: {} new app \"0\" fallback(s); reject or dead-letter instead:\n{}",
                sites.len(),
                sites.join("\n")
            )),
            Some((_, allowed, _)) if *allowed != sites.len() => violations.push(format!(
                "{file}: {} app \"0\" fallback(s), the allowlist says {allowed}; \
                 a new one must be removed, a fixed one must shrink ALLOWED:\n{}",
                sites.len(),
                sites.join("\n")
            )),
            Some(_) => {}
        }
    }
    for (file, allowed, _) in ALLOWED {
        if !found.contains_key(*file) {
            violations.push(format!(
                "{file}: allowlisted for {allowed} fallback(s) but none remain; remove it from ALLOWED"
            ));
        }
    }

    assert!(violations.is_empty(), "{}", violations.join("\n\n"));
}

#[test]
fn files_fixed_by_w11_t_stay_free_of_app_zero_fallbacks() {
    let root = workspace_root();
    let found = app_fallbacks(&root);
    for file in FIXED_BY_W11_T {
        assert!(
            root.join(file).is_file(),
            "{file} moved; update this guard together with the code"
        );
        assert!(
            !ALLOWED.iter().any(|(allowed, _, _)| allowed == file),
            "{file} must not be allowlisted"
        );
        assert!(
            !found.contains_key(*file),
            "{file} defaults a missing app to \"0\" again:\n{}",
            found[*file].join("\n")
        );
    }
}

#[test]
fn files_fixed_by_w12_t_stay_free_of_app_zero_fallbacks() {
    let root = workspace_root();
    let found = app_fallbacks(&root);
    for file in FIXED_BY_W12_T {
        assert!(
            root.join(file).is_file(),
            "{file} moved; update this guard together with the code"
        );
        assert!(
            !ALLOWED.iter().any(|(allowed, _, _)| allowed == file),
            "{file} must not be allowlisted"
        );
        assert!(
            !found.contains_key(*file),
            "{file} defaults a missing app to \"0\" again:\n{}",
            found[*file].join("\n")
        );
    }
}

#[test]
fn files_fixed_by_w13_d_stay_free_of_app_zero_fallbacks() {
    let root = workspace_root();
    let found = app_fallbacks(&root);
    for file in FIXED_BY_W13_D {
        assert!(
            root.join(file).is_file(),
            "{file} moved; update this guard together with the code"
        );
        assert!(
            !ALLOWED.iter().any(|(allowed, _, _)| allowed == file),
            "{file} must not be allowlisted"
        );
        assert!(
            !found.contains_key(*file),
            "{file} defaults a missing app to \"0\" again:\n{}",
            found[*file].join("\n")
        );
    }
}

/// 扫描器自检：每种写法都能认出来，不提应用的 "0" 不算，测试模块被跳过。
#[test]
fn the_scanner_recognises_each_fallback_shape() {
    let flagged = [
        r#"let app_id = ctx.app_id().unwrap_or("0");"#,
        "let app_id = ctx\n    .app_id()\n    .map(normalize_app_id)\n    .unwrap_or_else(|| \"0\".to_string());",
        r#"ctx = ctx.with_app_id("0");"#,
        r#"let app = req.app_id.clone().unwrap_or_else(|| "0".into());"#,
        r#"let t = AppRef { app_id: "0".to_string() };"#,
        r#"const DEFAULT_APP_ID: &str = "0";"#,
        "let app = ctx.app_id().unwrap_or(DEFAULT_APP_ID);",
        "#[serde(default = \"default_app_id\")]\npub app_id: String,",
        "normalize_app_id(ctx.app_id().unwrap_or_default())",
        r#"let app = env::var("X_APP_ID").unwrap_or_else(|_| "0".to_string());"#,
        r#"scope(app_id.or(Some("0")))"#,
    ];
    for source in flagged {
        assert_eq!(fallback_sites(source).len(), 1, "not recognised:\n{source}");
    }

    let ignored = [
        r#"let sender_id = sender_id.unwrap_or("0");"#,
        r#"let enabled = matches!(value, "0" | "false");"#,
        "let app = normalize_optional_app_id(ctx.app_id());\nlet uid = uid.unwrap_or_default();",
        "#[cfg(test)]\nmod tests {\n    fn f() { let t = ctx.app_id().unwrap_or(\"0\"); }\n}",
        "// let app_id = ctx.app_id().unwrap_or(\"0\");",
    ];
    for source in ignored {
        assert!(
            fallback_sites(source).is_empty(),
            "false positive:\n{source}"
        );
    }
}

fn app_fallbacks(root: &Path) -> BTreeMap<String, Vec<String>> {
    let mut found = BTreeMap::new();
    for file in rust_sources(root) {
        let relative = file
            .strip_prefix(root)
            .unwrap_or(&file)
            .to_string_lossy()
            .replace('\\', "/");
        let content = fs::read_to_string(&file).expect("read rust source");
        let sites = fallback_sites(&content);
        if !sites.is_empty() {
            found.insert(relative, sites);
        }
    }
    found
}

/// 返回生产代码中每处应用兜底所在的行（`行号: 原文`）。
fn fallback_sites(content: &str) -> Vec<String> {
    let lines = production_lines(content);
    // 去掉空白后拼成一串，记下每个字符所在的行，便于按语句判断。
    let mut text = String::new();
    let mut line_of = Vec::new();
    for (index, line) in lines.iter().enumerate() {
        let code = strip_line_comment(line);
        for ch in code.chars().filter(|ch| !ch.is_whitespace()) {
            text.push(ch);
            // `start` below is a byte offset, so record the line once per byte.
            line_of.extend(std::iter::repeat_n(index, ch.len_utf8()));
        }
        // 行尾当成语句内的分隔，不影响按 `;`、`{`、`}` 切语句。
    }

    let mut hit_lines = Vec::new();
    let mut record = |start: usize, needs: &str| {
        let statement_start = text[..start]
            .rfind([';', '{', '}'])
            .map(|position| position + 1)
            .unwrap_or(0);
        let statement_end = text[start..]
            .find([';', '{', '}'])
            .map(|position| start + position)
            .unwrap_or(text.len());
        let statement = &text[statement_start..statement_end];
        if mentions_app(statement) && statement.contains(needs) {
            let line = line_of[start];
            if !hit_lines.contains(&line) {
                hit_lines.push(line);
            }
        }
    };
    for pattern in FALLBACKS {
        for (start, _) in text.match_indices(pattern) {
            record(start, "");
        }
    }
    for pattern in IMPLICIT_FALLBACKS {
        for (start, _) in text.match_indices(pattern) {
            record(start, "normalize_app_id(");
        }
    }

    hit_lines.sort_unstable();
    hit_lines
        .into_iter()
        .map(|line| format!("  {}: {}", line + 1, lines[line].trim()))
        .collect()
}

fn strip_line_comment(line: &str) -> &str {
    let trimmed = line.trim_start();
    if trimmed.starts_with("//") {
        return "";
    }
    match line.find(" //") {
        Some(position) if !line[..position].contains('"') => &line[..position],
        _ => line,
    }
}

/// 去掉 `#[cfg(test)]` 模块后的源码行；被去掉的行留空，行号保持不变。
fn production_lines(content: &str) -> Vec<&str> {
    let mut output = Vec::new();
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
            output.push("");
            continue;
        }

        if trimmed.starts_with("#[cfg(test)]") {
            pending_test_cfg = true;
            output.push("");
            continue;
        }

        if pending_test_cfg && (trimmed.starts_with("mod ") || trimmed.starts_with("pub mod ")) {
            skipping_test_module = true;
            brace_depth = brace_delta(line);
            if brace_depth <= 0 {
                brace_depth = 1;
            }
            pending_test_cfg = false;
            output.push("");
            continue;
        }

        pending_test_cfg = false;
        output.push(line);
    }

    output
}

fn brace_delta(line: &str) -> isize {
    line.chars().filter(|ch| *ch == '{').count() as isize
        - line.chars().filter(|ch| *ch == '}').count() as isize
}

fn rust_sources(root: &Path) -> Vec<PathBuf> {
    let mut files = Vec::new();
    for entry in fs::read_dir(root).expect("read workspace root") {
        let entry = entry.expect("read workspace entry");
        let path = entry.path();
        let name = entry.file_name().to_string_lossy().into_owned();
        if path.is_dir() && !name.starts_with('.') && !SKIPPED_TOP_LEVEL.contains(&name.as_str()) {
            collect_rust_sources(&path, &mut files);
        }
    }
    files.sort();
    files
}

fn collect_rust_sources(dir: &Path, files: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir).expect("read source directory") {
        let entry = entry.expect("read source entry");
        let path = entry.path();
        let name = entry.file_name();
        let name = name.to_string_lossy();

        if path.is_dir() {
            if name.starts_with('.')
                || matches!(
                    name.as_ref(),
                    "target" | "tests" | "benches" | "examples" | "node_modules"
                )
            {
                continue;
            }
            collect_rust_sources(&path, files);
        } else if path.extension().is_some_and(|ext| ext == "rs")
            && !name.ends_with("_tests.rs")
            && name != "tests.rs"
        {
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

/// 语句里是否出现应用标识：按标识符切分，`app`、`apps`、`appId`、`app_x`、`x_app`、`x_app_y` 算，
/// `mapping`、`application`、`wrapper` 这类只是含有这三个字母的词不算。
fn mentions_app(statement: &str) -> bool {
    statement
        .split(|ch: char| !(ch.is_ascii_alphanumeric() || ch == '_'))
        .any(|token| {
            let lower = token.to_ascii_lowercase();
            lower
                .split('_')
                .any(|part| part == "app" || part == "apps" || part == "appid")
                || (token.starts_with("app")
                    && token[3..].starts_with(|c: char| c.is_ascii_uppercase()))
                || token.contains("App")
                    && token
                        .split("App")
                        .skip(1)
                        .all(|rest| !rest.starts_with(|c: char| c.is_ascii_lowercase()))
        })
}

#[test]
fn app_mentions_are_identifiers_not_substrings() {
    for yes in [
        "app_id",
        "ctx.app_id()",
        "appId",
        "apps",
        "AppId",
        "default_app",
        "x_app_y",
    ] {
        assert!(mentions_app(yes), "{yes}");
    }
    for no in ["mapping", "application", "wrapper", "Application", "happy"] {
        assert!(!mentions_app(no), "{no}");
    }
}
