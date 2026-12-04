//! Pin the exported management operation and status inventory.
use std::{collections::BTreeSet, path::PathBuf};

fn openapi_document() -> serde_json::Value {
    flare_admin_gateway::bootstrap::admin_openapi().unwrap()
}

const SNAPSHOT: &str = "tests/snapshots/admin_openapi_operations.txt";
const RESPONSES_SNAPSHOT: &str = "tests/snapshots/admin_openapi_responses.txt";

/// 文档里的每个管理操作：(`METHOD path`, 操作对象)。
fn admin_operations(doc: &serde_json::Value) -> Vec<(String, serde_json::Value)> {
    let mut operations = Vec::new();
    for (path, item) in doc["paths"].as_object().expect("paths object") {
        if !path.starts_with("/api/v1/admin/") {
            continue;
        }
        for (method, operation) in item.as_object().expect("path item") {
            operations.push((
                format!("{} {path}", method.to_ascii_uppercase()),
                operation.clone(),
            ));
        }
    }
    operations.sort_by(|a, b| a.0.cmp(&b.0));
    operations
}

/// 把快照与本次生成的内容比较；设了 `FLARE_CORE_UPDATE_SNAPSHOTS` 时先重写快照。
fn assert_snapshot(relative: &str, rendered: &str) {
    let snapshot = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(relative);
    if std::env::var_os("FLARE_CORE_UPDATE_SNAPSHOTS").is_some() {
        std::fs::write(&snapshot, rendered).unwrap();
    }
    let committed = std::fs::read_to_string(&snapshot).unwrap_or_default();
    assert_eq!(
        rendered, committed,
        "AdminApiDoc changed; review the diff of {relative} and rerun with FLARE_CORE_UPDATE_SNAPSHOTS=1"
    );
}

fn documented_operations() -> BTreeSet<String> {
    let doc = openapi_document();
    let mut operations = BTreeSet::new();
    for (path, item) in doc["paths"].as_object().expect("paths object") {
        for method in item.as_object().expect("path item").keys() {
            operations.insert(format!("{} {path}", method.to_ascii_uppercase()));
        }
    }
    operations
}

#[test]
fn openapi_operations_match_the_committed_snapshot() {
    let operations = documented_operations();
    let rendered: String = operations.iter().map(|op| format!("{op}\n")).collect();
    assert_snapshot(SNAPSHOT, &rendered);
    // 生成两次结果相同：路径集合与顺序不依赖散列表迭代顺序。
    assert_eq!(documented_operations(), operations);
}

/// 逐条列出每个管理操作文档里的应答：状态码与说明（含类型化原因）。改了任何一条错误映射或
/// 说明都会让快照不符，差异随接口变更一起评审。
#[test]
fn openapi_responses_match_the_committed_snapshot() {
    let doc = openapi_document();
    let mut rendered = String::new();
    for (operation_name, operation) in admin_operations(&doc) {
        let responses = operation["responses"].as_object().expect("responses");
        for (status, response) in responses {
            let description = response["description"].as_str().unwrap_or_default();
            assert!(
                !description.contains('\n'),
                "{operation_name} {status}: one line per response"
            );
            rendered.push_str(&format!("{operation_name} {status} {description}\n"));
        }
    }
    assert_snapshot(RESPONSES_SNAPSHOT, &rendered);
    assert_eq!(openapi_document(), doc);
}
