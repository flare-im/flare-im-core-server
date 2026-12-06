use std::collections::HashMap;

use super::transport_patch::{Keep, keep_stored_values};
use super::*;
use crate::domain::aggregate::HookTransportConfig;

const SECRET: &str = "w12w-never-read-back";
const HEADER_VALUE: &str = "Bearer w13h-header-never-read-back";
const METADATA_VALUE: &str = "w13h-metadata-never-read-back";

fn pairs(values: &[(&str, &str)]) -> HashMap<String, String> {
    values
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

/// update：值为空或等于掩码的键沿用已存的值（照读回写回不改取值），新值替换，请求里没有的
/// 键删除；没有已存值可沿用时报错，错误只带键名。
#[test]
fn masked_or_empty_values_on_update_keep_the_stored_ones() {
    let stored = pairs(&[
        ("Authorization", HEADER_VALUE),
        ("x-api-key", METADATA_VALUE),
        ("x-dropped", "w13h-dropped"),
    ]);
    // 键名大小写不同也认（HTTP 头与 gRPC metadata 的键不区分大小写）。
    let requested = pairs(&[
        ("Authorization", READ_BACK_VALUE_MASK),
        ("X-API-KEY", ""),
        ("x-new", "w13h-new"),
    ]);
    let kept = keep_stored_values("header", &requested, Keep::Stored(Some(&stored))).unwrap();
    assert_eq!(
        kept,
        pairs(&[
            ("Authorization", HEADER_VALUE),
            ("X-API-KEY", METADATA_VALUE),
            ("x-new", "w13h-new"),
        ])
    );

    for stored in [None, Some(&stored)] {
        let error = keep_stored_values(
            "metadata",
            &pairs(&[("x-unknown", READ_BACK_VALUE_MASK)]),
            Keep::Stored(stored),
        )
        .unwrap_err();
        assert!(error.contains("x-unknown"), "{error}");
        assert!(!error.contains("w13h"), "{error}");
    }
}

fn webhook(
    secret: &str,
    headers: &[(&str, &str)],
    metadata: &[(&str, &str)],
) -> HookTransportRequest {
    HookTransportRequest {
        kind: "webhook".into(),
        endpoint: "http://127.0.0.1:9/hook".into(),
        secret: secret.into(),
        headers: pairs(headers),
        metadata: pairs(metadata),
        timeout_ms: 1000,
        ..Default::default()
    }
}

/// create 没有已存值可沿用：掩码值报错（不把掩码当成取值存下）；清除签名密钥与新密钥同时
/// 出现报错，清除标志只认 `"true"`/`"false"`。
#[test]
fn create_rejects_the_mask_and_a_contradictory_clear_flag() {
    let masked = webhook("", &[("Authorization", READ_BACK_VALUE_MASK)], &[]);
    let error = HookTransportConfig::from_request(&masked).unwrap_err();
    assert!(error.contains("Authorization"), "{error}");

    let grpc = HookTransportRequest {
        kind: "grpc".into(),
        endpoint: "http://127.0.0.1:9".into(),
        metadata: pairs(&[("x-api-key", READ_BACK_VALUE_MASK)]),
        timeout_ms: 1000,
        ..Default::default()
    };
    assert!(HookTransportConfig::from_request(&grpc).is_err());

    let both = webhook(SECRET, &[], &[(WEBHOOK_CLEAR_SECRET_KEY, "true")]);
    let error = HookTransportConfig::from_request(&both).unwrap_err();
    assert!(!error.contains(SECRET), "{error}");
    let odd = webhook("", &[], &[(WEBHOOK_CLEAR_SECRET_KEY, "yes")]);
    assert!(HookTransportConfig::from_request(&odd).is_err());

    // 照读回的 metadata（`signing_secret_configured`）新建、清除标志为 "true" 且无密钥：
    // 都是不签名的 Webhook。
    for metadata in [
        [("signing_secret_configured", "true")],
        [(WEBHOOK_CLEAR_SECRET_KEY, "true")],
    ] {
        let transport =
            HookTransportConfig::from_request(&webhook("", &[("X-Service", "core")], &metadata))
                .unwrap();
        assert!(matches!(
            transport,
            HookTransportConfig::Webhook { secret: None, ref headers, .. }
                if headers.get("X-Service").map(String::as_str) == Some("core")
        ));
    }
}

#[test]
fn the_clear_flag_is_explicit() {
    let transport = |value: Option<&str>| HookTransportRequest {
        kind: "webhook".into(),
        metadata: value
            .map(|value| pairs(&[(WEBHOOK_CLEAR_SECRET_KEY, value)]))
            .unwrap_or_default(),
        ..Default::default()
    };
    assert_eq!(transport(None).clear_signing_secret_requested(), Ok(false));
    assert_eq!(
        transport(Some("false")).clear_signing_secret_requested(),
        Ok(false)
    );
    assert_eq!(
        transport(Some("true")).clear_signing_secret_requested(),
        Ok(true)
    );
    assert!(
        transport(Some("1"))
            .clear_signing_secret_requested()
            .is_err()
    );
}

const NEW_ENDPOINT: &str = "http://127.0.0.1:10/elsewhere";

fn stored_webhook(secret: Option<&str>) -> HookTransportConfig {
    HookTransportConfig::Webhook {
        endpoint: "http://127.0.0.1:9/hook".into(),
        secret: secret.map(str::to_string),
        headers: pairs(&[("Authorization", HEADER_VALUE), ("X-Note", "w14h-note")]),
    }
}

fn webhook_update(endpoint: &str, secret: &str, headers: &[(&str, &str)]) -> HookTransportRequest {
    HookTransportRequest {
        endpoint: endpoint.into(),
        ..webhook(secret, headers, &[])
    }
}

fn assert_target_changed(error: &str, names: &[&str]) {
    assert!(error.starts_with(TARGET_CHANGED), "{error}");
    for name in names {
        assert!(error.contains(name), "{error}");
    }
    for value in [HEADER_VALUE, METADATA_VALUE, SECRET, "w14h-note"] {
        assert!(!error.contains(value), "{error}");
    }
}

/// 端点不变：掩码与空值沿用库里的头与密钥（W13-H 的契约不变）。
#[test]
fn the_same_endpoint_keeps_the_stored_values() {
    let stored = stored_webhook(Some(SECRET));
    let request = webhook_update(
        "http://127.0.0.1:9/hook",
        "",
        &[("Authorization", READ_BACK_VALUE_MASK), ("X-Note", "")],
    );
    let updated = stored.apply_patch(&request).unwrap();
    assert!(matches!(
        updated,
        HookTransportConfig::Webhook { secret: Some(ref secret), ref headers, .. }
            if secret == SECRET
                && headers.get("Authorization").map(String::as_str) == Some(HEADER_VALUE)
                && headers.get("X-Note").map(String::as_str) == Some("w14h-note")
    ));
}

/// 端点变了：头的掩码或空值、空密钥都不沿用库里的值（否则改端点即可取回隐藏的
/// `Authorization` 与签名密钥）；报错以「delivery target changed」开头、只带键名。重新给出取值、
/// 新密钥或显式清除才放行。
#[test]
fn a_new_webhook_endpoint_does_not_inherit_header_values_or_the_secret() {
    let stored = stored_webhook(Some(SECRET));
    for value in [READ_BACK_VALUE_MASK, ""] {
        let request = webhook_update(
            NEW_ENDPOINT,
            "w14h-new-secret",
            &[("Authorization", value), ("X-Note", "w14h-new-note")],
        );
        let error = stored.apply_patch(&request).unwrap_err();
        assert_target_changed(&error, &["header 'Authorization'"]);
    }

    let resupplied = [
        ("Authorization", "Bearer w14h-new"),
        ("X-Note", "w14h-new-note"),
    ];
    let error = stored
        .apply_patch(&webhook_update(NEW_ENDPOINT, "", &resupplied))
        .unwrap_err();
    assert_target_changed(&error, &["signing secret", WEBHOOK_CLEAR_SECRET_KEY]);

    let updated = stored
        .apply_patch(&webhook_update(
            NEW_ENDPOINT,
            "w14h-new-secret",
            &resupplied,
        ))
        .unwrap();
    assert!(matches!(
        updated,
        HookTransportConfig::Webhook { ref endpoint, secret: Some(ref secret), ref headers }
            if endpoint == NEW_ENDPOINT
                && secret == "w14h-new-secret"
                && headers.get("Authorization").map(String::as_str) == Some("Bearer w14h-new")
    ));

    let mut clear = webhook_update(NEW_ENDPOINT, "", &resupplied);
    clear
        .metadata
        .insert(WEBHOOK_CLEAR_SECRET_KEY.into(), "true".into());
    assert!(matches!(
        stored.apply_patch(&clear).unwrap(),
        HookTransportConfig::Webhook { secret: None, .. }
    ));

    // 库里本来就没有密钥：新端点空密钥即不签名，没有可泄露的东西。
    assert!(matches!(
        stored_webhook(None)
            .apply_patch(&webhook_update(NEW_ENDPOINT, "", &resupplied))
            .unwrap(),
        HookTransportConfig::Webhook { secret: None, .. }
    ));
    // 没有带取值的头也不需要重新给。
    assert!(
        stored
            .apply_patch(&webhook_update(NEW_ENDPOINT, "w14h-s", &[]))
            .is_ok()
    );
}

fn stored_grpc() -> HookTransportConfig {
    HookTransportConfig::Grpc {
        endpoint: Some("http://127.0.0.1:9".into()),
        service_name: None,
        registry_type: None,
        namespace: None,
        load_balance: None,
        metadata: pairs(&[("x-api-key", METADATA_VALUE)]),
    }
}

fn grpc_update(change: impl FnOnce(&mut HookTransportRequest)) -> HookTransportRequest {
    let mut transport = HookTransportRequest {
        kind: "grpc".into(),
        endpoint: "http://127.0.0.1:9".into(),
        metadata: pairs(&[("x-api-key", READ_BACK_VALUE_MASK)]),
        timeout_ms: 1000,
        ..Default::default()
    };
    change(&mut transport);
    transport
}

/// gRPC：地址、服务名、注册中心、命名空间任一变化都算换了投递目标，metadata 的掩码不沿用；
/// 只改负载均衡或超时不算。换传输类型同样不沿用。
#[test]
fn a_new_grpc_target_does_not_inherit_metadata_values() {
    let stored = stored_grpc();
    let kept = stored
        .apply_patch(&grpc_update(|t| {
            t.load_balance = "random".into();
            t.timeout_ms = 2000;
        }))
        .unwrap();
    assert!(matches!(
        kept,
        HookTransportConfig::Grpc { ref metadata, .. }
            if metadata.get("x-api-key").map(String::as_str) == Some(METADATA_VALUE)
    ));

    for change in [
        (|t: &mut HookTransportRequest| t.endpoint = "http://127.0.0.1:10".into())
            as fn(&mut HookTransportRequest),
        |t| t.service_name = "attacker-hook".into(),
        |t| t.registry_type = "consul".into(),
        |t| t.namespace = "other".into(),
    ] {
        let error = stored.apply_patch(&grpc_update(change)).unwrap_err();
        assert_target_changed(&error, &["metadata 'x-api-key'"]);
    }

    // 新目标上重新给出取值即可。
    let resupplied = stored
        .apply_patch(&grpc_update(|t| {
            t.endpoint = "http://127.0.0.1:10".into();
            t.metadata.insert("x-api-key".into(), "w14h-new-key".into());
        }))
        .unwrap();
    assert!(matches!(
        resupplied,
        HookTransportConfig::Grpc { ref metadata, .. }
            if metadata.get("x-api-key").map(String::as_str) == Some("w14h-new-key")
    ));

    // Webhook 改成 gRPC（或反过来）也是换目标。
    let error = stored_webhook(Some(SECRET))
        .apply_patch(&grpc_update(|t| {
            t.metadata = pairs(&[("Authorization", READ_BACK_VALUE_MASK)])
        }))
        .unwrap_err();
    assert_target_changed(&error, &["metadata 'Authorization'"]);
    let error = stored
        .apply_patch(&webhook_update(
            "http://127.0.0.1:9",
            "",
            &[("x-api-key", READ_BACK_VALUE_MASK)],
        ))
        .unwrap_err();
    assert_target_changed(&error, &["header 'x-api-key'"]);
}

#[test]
fn an_empty_secret_on_update_keeps_the_stored_one() {
    assert_eq!(
        stored_webhook(Some(SECRET)).webhook_secret().as_deref(),
        Some(SECRET)
    );
    assert_eq!(stored_webhook(None).webhook_secret(), None);
    assert!(stored_webhook(Some(SECRET)).secret_configured());
    assert!(!stored_webhook(Some("")).secret_configured());
}
