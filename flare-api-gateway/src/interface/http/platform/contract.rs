//! The Core Platform contract (`contracts/platform/core-platform-v1.openapi.json`) as a test oracle:
//! every response body the tests see must conform to the schema the contract names for it.

use serde_json::Value;

const CONTRACT: &str =
    include_str!("../../../../../contracts/platform/core-platform-v1.openapi.json");

fn contract() -> Value {
    serde_json::from_str(CONTRACT).expect("the Core Platform contract is JSON")
}

/// The two operations this gateway serves, as the contract names them.
pub(super) const OPERATIONS: [(&str, &str); 2] = [
    (
        "/platform/v1/apps/{app_id}/conversations/{conversation_id}/system-messages",
        "post",
    ),
    (
        "/platform/v1/apps/{app_id}/conversations/{conversation_id}/participants",
        "get",
    ),
];

/// The scope the contract gives an operation.
pub(super) fn scope_of(path: &str, method: &str) -> String {
    contract()["paths"][path][method]["x-flare-scope"]
        .as_str()
        .unwrap_or_default()
        .to_owned()
}

/// Panics unless `value` conforms to `#/components/schemas/<schema>`.
pub(super) fn assert_conforms(schema: &str, value: &Value) {
    let spec = contract();
    let node = &spec["components"]["schemas"][schema];
    assert!(node.is_object(), "the contract has no schema {schema}");
    check(&spec, node, value, schema);
}

fn check(spec: &Value, node: &Value, value: &Value, at: &str) {
    if let Some(reference) = node["$ref"].as_str() {
        let name = reference.rsplit('/').next().unwrap_or_default();
        return check(spec, &spec["components"]["schemas"][name], value, at);
    }
    if let Some(allowed) = node["enum"].as_array() {
        assert!(
            allowed.contains(value),
            "{at}: {value} is not one of {allowed:?}"
        );
    }
    match node["type"].as_str() {
        Some("object") => {
            let object = value
                .as_object()
                .unwrap_or_else(|| panic!("{at}: {value} is not an object"));
            for key in node["required"].as_array().into_iter().flatten() {
                let key = key.as_str().unwrap_or_default();
                assert!(object.contains_key(key), "{at}: missing {key}");
            }
            let properties = node["properties"].as_object();
            for (key, field) in object {
                match properties.and_then(|properties| properties.get(key)) {
                    Some(property) => check(spec, property, field, &format!("{at}.{key}")),
                    None => assert!(
                        node["additionalProperties"] != Value::Bool(false),
                        "{at}: {key} is not in the contract"
                    ),
                }
            }
        }
        Some("array") => {
            let items = value
                .as_array()
                .unwrap_or_else(|| panic!("{at}: {value} is not an array"));
            if let Some(max) = node["maxItems"].as_u64() {
                assert!(items.len() as u64 <= max, "{at}: more than {max} items");
            }
            for (index, item) in items.iter().enumerate() {
                check(spec, &node["items"], item, &format!("{at}[{index}]"));
            }
        }
        Some("string") => {
            let text = value
                .as_str()
                .unwrap_or_else(|| panic!("{at}: {value} is not a string"));
            let length = text.chars().count() as u64;
            if let Some(min) = node["minLength"].as_u64() {
                assert!(length >= min, "{at}: shorter than {min}");
            }
            if let Some(max) = node["maxLength"].as_u64() {
                assert!(length <= max, "{at}: longer than {max}");
            }
        }
        Some("boolean") => assert!(value.is_boolean(), "{at}: {value} is not a boolean"),
        Some("integer") => assert!(
            value.is_i64() || value.is_u64(),
            "{at}: {value} is not an integer"
        ),
        _ => {}
    }
}

#[test]
fn the_oracle_rejects_what_the_contract_does_not_allow() {
    assert_conforms("Error", &serde_json::json!({"error":{"code":"NOT_FOUND"}}));
    for bad in [
        serde_json::json!({"error":{"code":"IM_NOT_FOUND"}}),
        serde_json::json!({"error":{"code":"NOT_FOUND","detail":"x"}}),
        serde_json::json!({"error":{}}),
    ] {
        assert!(
            std::panic::catch_unwind(|| assert_conforms("Error", &bad)).is_err(),
            "{bad}"
        );
    }
}
