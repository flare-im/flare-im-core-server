use super::*;
use crate::interface::grpc::hooks::test_support::signed_webhook_hook;
use prost::Message as _;

const SECRET: &str = "w12w-never-read-back";

/// 读回的配置不带签名密钥（W11-S1 F5）：应答编码后的字节里也找不到它，只说明已设置。
#[test]
fn webhook_configs_are_read_back_without_the_signing_secret() {
    for (secret, configured) in [(Some(SECRET), "true"), (None, "false")] {
        let item = signed_webhook_hook("wh", "http://127.0.0.1:9/hook", secret);
        let config = hook_config_item_to_protobuf("7", "tenant-a", "pre_send", &item).unwrap();
        let transport = config.transport.as_ref().unwrap();
        assert_eq!(transport.r#type, "webhook");
        assert!(transport.secret.is_empty());
        assert_eq!(
            transport
                .metadata
                .get(WEBHOOK_SECRET_CONFIGURED_KEY)
                .map(String::as_str),
            Some(configured)
        );
        let encoded = config.encode_to_vec();
        assert!(
            !encoded
                .windows(SECRET.len())
                .any(|window| window == SECRET.as_bytes())
        );
    }
}

const HEADER_VALUE: &str = "Bearer w13h-header-never-read-back";
const METADATA_VALUE: &str = "w13h-metadata-never-read-back";

/// 读回的 Webhook 自定义头与 gRPC metadata 只有键名与固定掩码（修复前原样返回取值，
/// 例如租户登记的 `Authorization: Bearer …`、`x-api-key`）。
#[test]
fn header_and_metadata_values_are_read_back_as_names_with_a_mask() {
    let mut webhook = signed_webhook_hook("wh", "http://127.0.0.1:9/hook", Some(SECRET));
    if let HookTransportConfig::Webhook { headers, .. } = &mut webhook.transport {
        headers.insert("Authorization".into(), HEADER_VALUE.into());
    }
    let mut grpc = signed_webhook_hook("g", "http://127.0.0.1:9", None);
    grpc.transport = HookTransportConfig::Grpc {
        endpoint: Some("http://127.0.0.1:9".into()),
        service_name: None,
        registry_type: None,
        namespace: None,
        load_balance: None,
        metadata: HashMap::from([("x-api-key".into(), METADATA_VALUE.into())]),
    };

    let config = hook_config_item_to_protobuf("7", "tenant-a", "pre_send", &webhook).unwrap();
    let transport = config.transport.as_ref().unwrap();
    assert_eq!(
        transport.headers,
        HashMap::from([(
            "Authorization".to_string(),
            READ_BACK_VALUE_MASK.to_string()
        )])
    );
    let encoded = config.encode_to_vec();

    let config = hook_config_item_to_protobuf("8", "tenant-a", "pre_send", &grpc).unwrap();
    let transport = config.transport.as_ref().unwrap();
    assert_eq!(
        transport.metadata,
        HashMap::from([("x-api-key".to_string(), READ_BACK_VALUE_MASK.to_string())])
    );
    for (bytes, value) in [
        (encoded, HEADER_VALUE),
        (config.encode_to_vec(), METADATA_VALUE),
    ] {
        assert!(
            !bytes
                .windows(value.len())
                .any(|window| window == value.as_bytes()),
            "a header or metadata value is read back"
        );
    }
}

/// update：值为空或等于掩码的键沿用已存的值（照读回写回不改取值），新值替换，请求里没有的
/// 键删除；没有已存值可沿用时报错，错误只带键名。
#[test]
fn masked_or_empty_values_on_update_keep_the_stored_ones() {
    let stored = HashMap::from([
        ("Authorization".to_string(), HEADER_VALUE.to_string()),
        ("x-api-key".to_string(), METADATA_VALUE.to_string()),
        ("x-dropped".to_string(), "w13h-dropped".to_string()),
    ]);
    let requested = HashMap::from([
        (
            "Authorization".to_string(),
            READ_BACK_VALUE_MASK.to_string(),
        ),
        // 键名大小写不同也认（HTTP 头与 gRPC metadata 的键不区分大小写）。
        ("X-API-KEY".to_string(), String::new()),
        ("x-new".to_string(), "w13h-new".to_string()),
    ]);
    let kept = keep_stored_values("header", &requested, Keep::Stored(Some(&stored))).unwrap();
    assert_eq!(
        kept,
        HashMap::from([
            ("Authorization".to_string(), HEADER_VALUE.to_string()),
            ("X-API-KEY".to_string(), METADATA_VALUE.to_string()),
            ("x-new".to_string(), "w13h-new".to_string()),
        ])
    );

    for stored in [None, Some(&stored)] {
        let error = keep_stored_values(
            "metadata",
            &HashMap::from([("x-unknown".to_string(), READ_BACK_VALUE_MASK.to_string())]),
            Keep::Stored(stored),
        )
        .unwrap_err();
        assert!(error.contains("x-unknown"), "{error}");
        assert!(!error.contains("w13h"), "{error}");
    }
}

fn create_request(transport: HookTransport) -> CreateHookConfigRequest {
    CreateHookConfigRequest {
        name: "wh".into(),
        hook_type: "pre_send".into(),
        tenant_id: "tenant-a".into(),
        order: 900,
        transport: Some(transport),
        ..Default::default()
    }
}

/// create 没有已存值可沿用：掩码值报错（不把掩码当成取值存下）；清除签名密钥与新密钥同时
/// 出现报错，清除标志只认 `"true"`/`"false"`。
#[test]
fn create_rejects_the_mask_and_a_contradictory_clear_flag() {
    let webhook = |secret: &str, headers: &[(&str, &str)], metadata: &[(&str, &str)]| {
        create_request(HookTransport {
            r#type: "webhook".into(),
            endpoint: "http://127.0.0.1:9/hook".into(),
            secret: secret.into(),
            headers: headers
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
            metadata: metadata
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect(),
            timeout_ms: 1000,
            ..Default::default()
        })
    };
    let masked = webhook("", &[("Authorization", READ_BACK_VALUE_MASK)], &[]);
    let error = protobuf_to_hook_config_item(&masked, None).unwrap_err();
    assert!(error.to_string().contains("Authorization"), "{error}");

    let grpc = create_request(HookTransport {
        r#type: "grpc".into(),
        endpoint: "http://127.0.0.1:9".into(),
        metadata: HashMap::from([("x-api-key".into(), READ_BACK_VALUE_MASK.into())]),
        timeout_ms: 1000,
        ..Default::default()
    });
    assert!(protobuf_to_hook_config_item(&grpc, None).is_err());

    let both = webhook(SECRET, &[], &[(WEBHOOK_CLEAR_SECRET_KEY, "true")]);
    let error = protobuf_to_hook_config_item(&both, None).unwrap_err();
    assert!(!error.to_string().contains(SECRET), "{error}");
    let odd = webhook("", &[], &[(WEBHOOK_CLEAR_SECRET_KEY, "yes")]);
    assert!(protobuf_to_hook_config_item(&odd, None).is_err());

    // 照读回的 metadata（`signing_secret_configured`）新建、清除标志为 "true" 且无密钥：
    // 都是不签名的 Webhook。
    for metadata in [
        [(WEBHOOK_SECRET_CONFIGURED_KEY, "true")],
        [(WEBHOOK_CLEAR_SECRET_KEY, "true")],
    ] {
        let item =
            protobuf_to_hook_config_item(&webhook("", &[("X-Service", "core")], &metadata), None)
                .unwrap();
        assert!(matches!(
            item.transport,
            HookTransportConfig::Webhook { secret: None, ref headers, .. }
                if headers.get("X-Service").map(String::as_str) == Some("core")
        ));
    }
}

#[test]
fn the_clear_flag_is_explicit() {
    let transport = |value: Option<&str>| HookTransport {
        r#type: "webhook".into(),
        metadata: value
            .map(|value| HashMap::from([(WEBHOOK_CLEAR_SECRET_KEY.into(), value.into())]))
            .unwrap_or_default(),
        ..Default::default()
    };
    assert_eq!(clear_signing_secret_requested(&transport(None)), Ok(false));
    assert_eq!(
        clear_signing_secret_requested(&transport(Some("false"))),
        Ok(false)
    );
    assert_eq!(
        clear_signing_secret_requested(&transport(Some("true"))),
        Ok(true)
    );
    assert!(clear_signing_secret_requested(&transport(Some("1"))).is_err());
}

const NEW_ENDPOINT: &str = "http://127.0.0.1:10/elsewhere";

fn stored_webhook(secret: Option<&str>) -> HookTransportConfig {
    HookTransportConfig::Webhook {
        endpoint: "http://127.0.0.1:9/hook".into(),
        secret: secret.map(str::to_string),
        headers: HashMap::from([
            ("Authorization".to_string(), HEADER_VALUE.to_string()),
            ("X-Note".to_string(), "w14h-note".to_string()),
        ]),
    }
}

fn webhook_update(endpoint: &str, secret: &str, headers: &[(&str, &str)]) -> HookTransport {
    HookTransport {
        r#type: "webhook".into(),
        endpoint: endpoint.into(),
        secret: secret.into(),
        headers: headers
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect(),
        timeout_ms: 1000,
        ..Default::default()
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
    let updated = updated_transport(&request, &stored).unwrap();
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
        let error = updated_transport(&request, &stored).unwrap_err();
        assert_target_changed(&error, &["header 'Authorization'"]);
    }

    let resupplied = [
        ("Authorization", "Bearer w14h-new"),
        ("X-Note", "w14h-new-note"),
    ];
    let error =
        updated_transport(&webhook_update(NEW_ENDPOINT, "", &resupplied), &stored).unwrap_err();
    assert_target_changed(&error, &["signing secret", WEBHOOK_CLEAR_SECRET_KEY]);

    let updated = updated_transport(
        &webhook_update(NEW_ENDPOINT, "w14h-new-secret", &resupplied),
        &stored,
    )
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
        updated_transport(&clear, &stored).unwrap(),
        HookTransportConfig::Webhook { secret: None, .. }
    ));

    // 库里本来就没有密钥：新端点空密钥即不签名，没有可泄露的东西。
    assert!(matches!(
        updated_transport(
            &webhook_update(NEW_ENDPOINT, "", &resupplied),
            &stored_webhook(None)
        )
        .unwrap(),
        HookTransportConfig::Webhook { secret: None, .. }
    ));
    // 没有带取值的头也不需要重新给。
    assert!(updated_transport(&webhook_update(NEW_ENDPOINT, "w14h-s", &[]), &stored).is_ok());
}

fn stored_grpc() -> HookTransportConfig {
    HookTransportConfig::Grpc {
        endpoint: Some("http://127.0.0.1:9".into()),
        service_name: None,
        registry_type: None,
        namespace: None,
        load_balance: None,
        metadata: HashMap::from([("x-api-key".to_string(), METADATA_VALUE.to_string())]),
    }
}

fn grpc_update(change: impl FnOnce(&mut HookTransport)) -> HookTransport {
    let mut transport = HookTransport {
        r#type: "grpc".into(),
        endpoint: "http://127.0.0.1:9".into(),
        metadata: HashMap::from([("x-api-key".to_string(), READ_BACK_VALUE_MASK.to_string())]),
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
    let kept = updated_transport(
        &grpc_update(|t| {
            t.load_balance = "random".into();
            t.timeout_ms = 2000;
        }),
        &stored,
    )
    .unwrap();
    assert!(matches!(
        kept,
        HookTransportConfig::Grpc { ref metadata, .. }
            if metadata.get("x-api-key").map(String::as_str) == Some(METADATA_VALUE)
    ));

    for change in [
        (|t: &mut HookTransport| t.endpoint = "http://127.0.0.1:10".into())
            as fn(&mut HookTransport),
        |t| t.service_name = "attacker-hook".into(),
        |t| t.registry_type = "consul".into(),
        |t| t.namespace = "other".into(),
    ] {
        let error = updated_transport(&grpc_update(change), &stored).unwrap_err();
        assert_target_changed(&error, &["metadata 'x-api-key'"]);
    }

    // 新目标上重新给出取值即可。
    let resupplied = updated_transport(
        &grpc_update(|t| {
            t.endpoint = "http://127.0.0.1:10".into();
            t.metadata.insert("x-api-key".into(), "w14h-new-key".into());
        }),
        &stored,
    )
    .unwrap();
    assert!(matches!(
        resupplied,
        HookTransportConfig::Grpc { ref metadata, .. }
            if metadata.get("x-api-key").map(String::as_str) == Some("w14h-new-key")
    ));

    // Webhook 改成 gRPC（或反过来）也是换目标。
    let error = updated_transport(
        &grpc_update(|t| {
            t.metadata = HashMap::from([("Authorization".into(), READ_BACK_VALUE_MASK.into())])
        }),
        &stored_webhook(Some(SECRET)),
    )
    .unwrap_err();
    assert_target_changed(&error, &["metadata 'Authorization'"]);
    let error = updated_transport(
        &webhook_update(
            "http://127.0.0.1:9",
            "",
            &[("x-api-key", READ_BACK_VALUE_MASK)],
        ),
        &stored,
    )
    .unwrap_err();
    assert_target_changed(&error, &["header 'x-api-key'"]);
}

#[test]
fn an_empty_secret_on_update_keeps_the_stored_one() {
    let stored = signed_webhook_hook("wh", "http://127.0.0.1:9/hook", Some(SECRET));
    assert_eq!(
        stored_webhook_secret(&stored.transport).as_deref(),
        Some(SECRET)
    );
    let unsigned = signed_webhook_hook("wh", "http://127.0.0.1:9/hook", None);
    assert_eq!(stored_webhook_secret(&unsigned.transport), None);
}
