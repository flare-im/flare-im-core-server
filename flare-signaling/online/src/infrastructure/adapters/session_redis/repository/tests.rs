use super::admission_tests::{admit_with, record};
use super::*;
use crate::domain::write_repo::parse_tenant_session_member;

#[test]
fn legacy_record_without_tenant_or_physical_connection_is_not_accepted() {
    let payload = r#"{"conversation_id":"c1","gateway_id":"g","server_id":"s","device_id":"d1","device_platform":"ios","last_seen":1,"device_priority":2,"token_version":0}"#;
    assert!(RedisConversationRepository::parse_record(payload).is_err());

    let with_tenant = r#"{"conversation_id":"c1","gateway_id":"g","server_id":"s","device_id":"d1","device_platform":"ios","last_seen":1,"device_priority":2,"token_version":0,"tenant_id":"acme"}"#;
    assert!(RedisConversationRepository::parse_record(with_tenant).is_err());
    let with_tenant = r#"{"conversation_id":"c1","gateway_id":"g","server_id":"s","device_id":"d1","device_platform":"ios","connection_id":"physical-1","created_at":1,"last_seen":1,"device_priority":2,"token_version":0,"tenant_id":"acme"}"#;
    assert_eq!(
        RedisConversationRepository::parse_record(with_tenant)
            .unwrap()
            .tenant_id,
        "acme"
    );
}

/// 设备状态在会话记录里的格式是与推送路由共用的：字段名、小写取值、毫秒时间戳；原有的
/// `device_id`、`device_platform` 不变。写出的记录读回来是同一个设备状态。
#[test]
fn the_session_record_carries_the_device_state_in_the_shared_format() {
    let mut connection = Connection::create(crate::domain::aggregate::ConnectionCreateParams {
        user_id: UserId::new("u1".to_string()).unwrap(),
        device_id: DeviceId::new("phone".to_string()).unwrap(),
        tenant_id: "acme".to_string(),
        device_platform: "ios".to_string(),
        server_id: "s".to_string(),
        gateway_id: "g".to_string(),
        device_priority: DevicePriority::from_i32(2),
        token_version: TokenVersion::from(0),
        initial_quality: None,
        app_state: DeviceAppState::Standby,
        attention: DeviceAttention::Attentive,
    });
    let connected = RedisConversationRepository::record_from_connection(&connection);
    let json = serde_json::to_value(&connected).unwrap();
    assert_eq!(json["app_state"], "standby");
    assert_eq!(json["attention"], "attentive");
    assert_eq!(
        json["state_since_ms"],
        connection.created_at().timestamp_millis()
    );
    assert_eq!(json["badge"], 0);

    let parked_at = connection.created_at() + chrono::Duration::seconds(5);
    connection.report_device_state(
        DeviceStateUpdate {
            app_state: DeviceAppState::Parking,
            attention: DeviceAttention::Idle,
            badge: 3,
        },
        parked_at,
    );
    let parked = RedisConversationRepository::record_from_connection(&connection);
    let json = serde_json::to_value(&parked).unwrap();
    assert_eq!(json["app_state"], "parking");
    assert_eq!(json["attention"], "idle");
    assert_eq!(json["state_since_ms"], parked_at.timestamp_millis());
    assert_eq!(json["badge"], 3);
    assert_eq!(json["device_id"], "phone");
    assert_eq!(json["device_platform"], "ios");

    let restored = RedisConversationRepository::connection_from_record(
        connection.user_id(),
        RedisConversationRepository::parse_record(&json.to_string()).unwrap(),
    )
    .unwrap();
    assert_eq!(restored.app_state(), DeviceAppState::Parking);
    assert_eq!(restored.attention(), DeviceAttention::Idle);
    assert_eq!(
        restored.state_since().timestamp_millis(),
        parked_at.timestamp_millis()
    );
    assert_eq!(restored.badge(), 3);

    // 后台、不能自己提示：记录里是 `deferred`，读回来是同一个状态。
    let deferred_at = parked_at + chrono::Duration::seconds(5);
    connection.report_device_state(
        DeviceStateUpdate {
            app_state: DeviceAppState::Deferred,
            attention: DeviceAttention::Unspecified,
            badge: 4,
        },
        deferred_at,
    );
    let deferred = RedisConversationRepository::record_from_connection(&connection);
    let json = serde_json::to_value(&deferred).unwrap();
    assert_eq!(json["app_state"], "deferred");
    assert_eq!(json["state_since_ms"], deferred_at.timestamp_millis());
    let restored = RedisConversationRepository::connection_from_record(
        connection.user_id(),
        RedisConversationRepository::parse_record(&json.to_string()).unwrap(),
    )
    .unwrap();
    assert_eq!(restored.app_state(), DeviceAppState::Deferred);
    assert!(restored.app_state().alerts_owned_by_push());
    assert_eq!(
        restored.state_since().timestamp_millis(),
        deferred_at.timestamp_millis()
    );
    assert_eq!(restored.badge(), 4);
}

/// 没有设备状态字段的记录：前台、注意力未指定、`state_since_ms` 与角标为 0。
#[test]
fn a_record_without_device_state_fields_reads_as_active() {
    let payload = r#"{"conversation_id":"c1","gateway_id":"g","server_id":"s","device_id":"d1","device_platform":"ios","connection_id":"physical-1","created_at":1,"last_seen":1,"device_priority":2,"token_version":0,"tenant_id":"acme"}"#;
    let record = RedisConversationRepository::parse_record(payload).unwrap();
    assert_eq!(record.app_state, DeviceAppState::Active);
    assert_eq!(record.attention, DeviceAttention::Unspecified);
    assert_eq!(record.state_since_ms, 0);
    assert_eq!(record.badge, 0);
    // 取值是固定的四个名字，别的写法不接受。
    let deferred = payload.replacen('{', r#"{"app_state":"deferred","#, 1);
    assert_eq!(
        RedisConversationRepository::parse_record(&deferred)
            .unwrap()
            .app_state,
        DeviceAppState::Deferred
    );
    let unknown = payload.replacen('{', r#"{"app_state":"background","#, 1);
    assert!(RedisConversationRepository::parse_record(&unknown).is_err());
}

#[test]
fn tenant_index_key_and_member_shape() {
    assert_eq!(
        RedisConversationRepository::connection_key("a", "same"),
        "session:a:same"
    );
    assert_eq!(
        RedisConversationRepository::connection_key("b", "same"),
        "session:b:same"
    );
    assert_ne!(
        RedisConversationRepository::connection_key("a", "same"),
        RedisConversationRepository::connection_key("b", "same")
    );
    assert_eq!(
        RedisConversationRepository::tenant_sessions_key("acme"),
        "tenant:sessions:acme"
    );
    assert_eq!(tenant_session_member("u1", "d1"), "v2:2:u1:d1");
    assert_eq!(
        parse_tenant_session_member("v2:4:u:a::d:1"),
        Some(("u:a:", "d:1"))
    );
    assert_eq!(parse_tenant_session_member("u1:d1"), None);
}
#[tokio::test]
#[ignore = "requires isolated FLARE_CORE_TEST_REDIS_URL"]
async fn identity_tombstone_fences_pending_admission_without_rejecting_new_sid_or_other_tenant() {
    let client = redis::Client::open(std::env::var("FLARE_CORE_TEST_REDIS_URL").unwrap()).unwrap();
    let mut conn = ConnectionManager::new(client).await.unwrap();
    let tenant = format!("identity-{}", uuid::Uuid::new_v4().simple());
    let other = format!("identity-{}", uuid::Uuid::new_v4().simple());
    let tombstone = RedisConversationRepository::identity_revocations_key(&tenant, "shared-user");
    let old_sid = uuid::Uuid::new_v4().to_string();
    let _: () = conn.sadd(&tombstone, &old_sid).await.unwrap();
    let key = RedisConversationRepository::connection_key(&tenant, "shared-user");
    let index = RedisConversationRepository::tenant_sessions_key(&tenant);
    let mut old = record(&tenant, "old-device", "pending-old", 1);
    old.identity_session_id = Some(old_sid.clone());
    let denied: redis::RedisResult<String> = redis::Script::new(ADMIT_CONNECTION_SCRIPT)
        .key(&key)
        .key(&index)
        .key(gateway_conns_key(&old.gateway_id))
        .key(&tombstone)
        .arg(&old.conversation_id)
        .arg(serde_json::to_string(&old).unwrap())
        .arg(60)
        .arg(admission_strategy_code(DeviceConflictStrategy::Coexist))
        .arg(10)
        .arg(tenant_session_member_prefix("shared-user"))
        .arg("shared-user")
        .arg(flare_im_core_service_kit::gateway::lease::CONNS_KEY_PREFIX)
        .invoke_async(&mut conn)
        .await;
    assert!(denied.unwrap_err().to_string().contains("TOKEN_REVOKED"));
    let count: usize = conn.hlen(&key).await.unwrap();
    assert_eq!(
        count, 0,
        "revocation must precede all admission/index side effects"
    );
    let mut new = record(&tenant, "new-device", "new-connection", 2);
    new.identity_session_id = Some(uuid::Uuid::new_v4().to_string());
    assert!(
        admit_with(
            &mut conn,
            &key,
            &index,
            &new,
            DeviceConflictStrategy::Coexist,
            10
        )
        .await
        .is_empty()
    );
    let other_key = RedisConversationRepository::connection_key(&other, "shared-user");
    let other_index = RedisConversationRepository::tenant_sessions_key(&other);
    let mut independent = record(&other, "old-device", "other-connection", 1);
    independent.identity_session_id = Some(old_sid);
    assert!(
        admit_with(
            &mut conn,
            &other_key,
            &other_index,
            &independent,
            DeviceConflictStrategy::Coexist,
            10
        )
        .await
        .is_empty()
    );
    let _: () = redis::pipe()
        .del(&key)
        .ignore()
        .del(&index)
        .ignore()
        .del(&other_key)
        .ignore()
        .del(&other_index)
        .ignore()
        .del(&tombstone)
        .ignore()
        .del(gateway_conns_key(&new.gateway_id))
        .ignore()
        .del(gateway_conns_key(&independent.gateway_id))
        .ignore()
        .query_async(&mut conn)
        .await
        .unwrap();
}
