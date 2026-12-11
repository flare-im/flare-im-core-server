use super::*;
use crate::domain::write_repo::EvictionCause;

#[tokio::test]
#[ignore = "requires isolated FLARE_CORE_TEST_REDIS_URL"]
async fn a_delayed_kick_never_removes_or_targets_the_replacement_connection() {
    let client = redis::Client::open(std::env::var("FLARE_CORE_TEST_REDIS_URL").unwrap()).unwrap();
    let mut conn = ConnectionManager::new(client).await.unwrap();
    let app = format!("kick-{}", uuid::Uuid::new_v4().simple());
    let key = RedisConversationRepository::connection_key(&app, "same");
    let index = RedisConversationRepository::app_sessions_key(&app);
    let old = record(&app, "device", "old", 1);
    let new = record(&app, "device", "new", 2);
    let _: () = redis::pipe()
        .hset(
            &key,
            &old.conversation_id,
            serde_json::to_string(&old).unwrap(),
        )
        .ignore()
        .hset(
            &key,
            &new.conversation_id,
            serde_json::to_string(&new).unwrap(),
        )
        .ignore()
        .sadd(
            &index,
            crate::domain::write_repo::app_session_member("same", "device"),
        )
        .ignore()
        .query_async(&mut conn)
        .await
        .unwrap();
    let physical: Option<String> = redis::Script::new(REMOVE_FOR_KICK)
        .key(&key)
        .key(&index)
        .arg(&old.conversation_id)
        .arg(&app)
        .arg(app_session_member_prefix("same"))
        .invoke_async(&mut conn)
        .await
        .unwrap();
    assert_eq!(physical.as_deref(), Some("old"));
    let surviving: bool = conn.hexists(&key, &new.conversation_id).await.unwrap();
    assert!(surviving);
    let indexed: bool = conn
        .sismember(
            &index,
            crate::domain::write_repo::app_session_member("same", "device"),
        )
        .await
        .unwrap();
    assert!(indexed);
    let repeated: Option<String> = redis::Script::new(REMOVE_FOR_KICK)
        .key(&key)
        .key(&index)
        .arg(&old.conversation_id)
        .arg(&app)
        .arg(app_session_member_prefix("same"))
        .invoke_async(&mut conn)
        .await
        .unwrap();
    assert!(repeated.is_none());
    let removed: usize = redis::Script::new(UNINDEX_IF_ABSENT)
        .key(&key)
        .key(&index)
        .arg(&app)
        .arg("device")
        .arg(crate::domain::write_repo::app_session_member(
            "same", "device",
        ))
        .invoke_async(&mut conn)
        .await
        .unwrap();
    assert_eq!(
        removed, 0,
        "stale cleanup must preserve the newly admitted index"
    );
    let wrong: redis::RedisResult<Option<String>> = redis::Script::new(REMOVE_FOR_KICK)
        .key(&key)
        .key(&index)
        .arg(&new.conversation_id)
        .arg("other")
        .arg(app_session_member_prefix("same"))
        .invoke_async(&mut conn)
        .await;
    assert!(wrong.is_err());
    let _: () = redis::pipe()
        .del(&key)
        .ignore()
        .del(&index)
        .ignore()
        .del(gateway_conns_key(&test_gateway(&app)))
        .ignore()
        .query_async(&mut conn)
        .await
        .unwrap();
}

pub(super) fn record(
    app: &str,
    device: &str,
    physical: &str,
    created_at: i64,
) -> RedisConnectionRecord {
    record_on(app, device, "ios", physical, created_at)
}

fn test_gateway(app: &str) -> String {
    format!("{app}-gw")
}

fn record_on(
    app: &str,
    device: &str,
    platform: &str,
    physical: &str,
    created_at: i64,
) -> RedisConnectionRecord {
    RedisConnectionRecord {
        conversation_id: format!("session-{physical}"),
        // 每个应用一台网关：用例并发跑也不会共用同一个 gw:conns 集合。
        gateway_id: test_gateway(app),
        server_id: "test-server".into(),
        device_id: device.into(),
        device_platform: platform.into(),
        connection_id: physical.into(),
        created_at,
        last_seen: created_at,
        device_priority: 2,
        token_version: 0,
        app_id: app.into(),
        identity_session_id: None,
        app_state: DeviceAppState::Active,
        attention: DeviceAttention::Unspecified,
        state_since_ms: created_at,
        badge: 0,
    }
}

async fn admit(
    conn: &mut ConnectionManager,
    key: &str,
    index: &str,
    item: &RedisConnectionRecord,
) -> Vec<EvictedConnection> {
    admit_with(conn, key, index, item, DeviceConflictStrategy::Coexist, 1).await
}

pub(super) async fn admit_with(
    conn: &mut ConnectionManager,
    key: &str,
    index: &str,
    item: &RedisConnectionRecord,
    strategy: DeviceConflictStrategy,
    max_devices: u32,
) -> Vec<EvictedConnection> {
    let encoded: String = redis::Script::new(ADMIT_CONNECTION_SCRIPT)
        .key(key)
        .key(index)
        .key(gateway_conns_key(&item.gateway_id))
        .key(RedisConversationRepository::identity_revocations_key(
            &item.app_id,
            "shared-user",
        ))
        .arg(&item.conversation_id)
        .arg(serde_json::to_string(item).unwrap())
        .arg(60)
        .arg(admission_strategy_code(strategy))
        .arg(max_devices)
        .arg(app_session_member_prefix("shared-user"))
        .arg("shared-user")
        .arg(flare_im_core_service_kit::gateway::lease::CONNS_KEY_PREFIX)
        .invoke_async(conn)
        .await
        .unwrap();
    serde_json::from_str(&encoded).unwrap()
}

fn test_repository(url: &str) -> RedisConversationRepository {
    RedisConversationRepository::new(
        Arc::new(redis::Client::open(url).unwrap()),
        RedisSessionSettings {
            ttl_seconds: 60,
            redis_url: url.to_string(),
            kick_redis_url: url.to_string(),
            kick_channel: format!("flare-test-{}:kick", uuid::Uuid::new_v4().simple()),
        },
    )
}

fn connection_on(app: &str, user: &str, device: &str, gateway: &str) -> Connection {
    Connection::create(crate::domain::aggregate::ConnectionCreateParams {
        user_id: UserId::new(user.to_string()).unwrap(),
        device_id: DeviceId::new(device.to_string()).unwrap(),
        app_id: app.to_string(),
        device_platform: "ios".to_string(),
        server_id: gateway.to_string(),
        gateway_id: gateway.to_string(),
        device_priority: DevicePriority::from_i32(2),
        token_version: TokenVersion::from(0),
        initial_quality: None,
        app_state: DeviceAppState::Active,
        attention: DeviceAttention::Unspecified,
    })
}

async fn stored(conn: &mut ConnectionManager, key: &str, field: &str) -> RedisConnectionRecord {
    let raw: String = conn.hget(key, field).await.unwrap();
    RedisConversationRepository::parse_record(&raw).unwrap()
}

async fn redis_now_ms(conn: &mut ConnectionManager) -> i64 {
    let (seconds, micros): (i64, i64) = redis::cmd("TIME").query_async(conn).await.unwrap();
    seconds * 1000 + micros / 1000
}

/// 设备状态上报只重写那条会话的应用状态、注意力与角标：`state_since_ms` 在应用状态变化时
/// 按 Redis 时钟前移，同一状态下不动；`last_seen`、TTL 与其余字段不变。心跳重写记录后这四个
/// 字段还在；会话不存在返回 `false`；同设备重连接替后新记录带自己的初始状态。
/// Run with `FLARE_CORE_TEST_REDIS_URL` pointing at an isolated Redis instance.
#[tokio::test]
#[ignore = "requires FLARE_CORE_TEST_REDIS_URL"]
async fn a_device_state_report_rewrites_only_the_device_state_of_that_session() {
    use DeviceAppState::{Active, Deferred, Parking};
    use DeviceAttention::{Attentive, Idle, Unspecified};

    let url = std::env::var("FLARE_CORE_TEST_REDIS_URL").expect("FLARE_CORE_TEST_REDIS_URL");
    let repository = test_repository(&url);
    let mut conn = ConnectionManager::new(redis::Client::open(url.as_str()).unwrap())
        .await
        .unwrap();
    let app = format!(
        "dstate-{}",
        &uuid::Uuid::new_v4().simple().to_string()[..12]
    );
    let gateway = format!("{app}-gw");
    let key = RedisConversationRepository::connection_key(&app, "u:1");
    let update = |app_state, attention, badge| DeviceStateUpdate {
        app_state,
        attention,
        badge,
    };

    let session = connection_on(&app, "u:1", "phone", &gateway);
    let field = session.id().as_str();
    repository
        .admit_connection(&session, "phys-1", DeviceConflictStrategy::Coexist, 0)
        .await
        .unwrap();
    let admitted = stored(&mut conn, &key, field).await;
    assert_eq!(admitted.app_state, Active);
    assert_eq!(admitted.attention, Unspecified);
    assert_eq!(
        admitted.state_since_ms,
        session.state_since().timestamp_millis()
    );
    assert_eq!(admitted.badge, 0);
    let _: bool = conn.expire(&key, 30).await.unwrap();

    // 同一应用状态：只改注意力与角标，不重新计时。
    assert!(
        repository
            .report_device_state(
                &app,
                session.id(),
                session.user_id(),
                update(Active, Attentive, 4)
            )
            .await
            .unwrap()
    );
    let same = stored(&mut conn, &key, field).await;
    assert_eq!(
        (same.app_state, same.attention, same.badge),
        (Active, Attentive, 4)
    );
    assert_eq!(same.state_since_ms, admitted.state_since_ms);

    // 应用状态变化：按 Redis 时钟前移。
    let before = redis_now_ms(&mut conn).await;
    assert!(
        repository
            .report_device_state(
                &app,
                session.id(),
                session.user_id(),
                update(Parking, Idle, 6)
            )
            .await
            .unwrap()
    );
    let after = redis_now_ms(&mut conn).await;
    let parked = stored(&mut conn, &key, field).await;
    assert_eq!(
        (parked.app_state, parked.attention, parked.badge),
        (Parking, Idle, 6)
    );
    assert!(
        (before..=after).contains(&parked.state_since_ms),
        "state_since_ms {} must come from the Redis clock ({before}..={after})",
        parked.state_since_ms
    );

    // 其余字段与 TTL 不动：上报不算心跳。
    assert_eq!(parked.connection_id, "phys-1");
    assert_eq!(parked.device_id, "phone");
    assert_eq!(parked.device_platform, "ios");
    assert_eq!(parked.gateway_id, gateway);
    assert_eq!(parked.created_at, admitted.created_at);
    assert_eq!(parked.last_seen, admitted.last_seen);
    let ttl: i64 = conn.ttl(&key).await.unwrap();
    assert!(ttl <= 30, "a state report must not refresh the session TTL");

    // 心跳重写整条记录，设备状态还在；聚合读回的也是它。
    repository
        .touch_connection(&app, session.id(), session.user_id())
        .await
        .unwrap();
    let touched = stored(&mut conn, &key, field).await;
    assert_eq!(
        (
            touched.app_state,
            touched.attention,
            touched.badge,
            touched.state_since_ms
        ),
        (Parking, Idle, 6, parked.state_since_ms)
    );
    let restored = repository
        .get_user_connections(&app, session.user_id())
        .await
        .unwrap();
    assert_eq!(restored.len(), 1);
    assert_eq!(restored[0].app_state(), Parking);
    assert_eq!(restored[0].attention(), Idle);
    assert_eq!(restored[0].badge(), 6);
    assert_eq!(
        restored[0].state_since().timestamp_millis(),
        parked.state_since_ms
    );

    // 后台、不能自己提示：脚本写进记录的取值是 `deferred`，又是一次应用状态变化；心跳重写
    // 之后还在。
    let before = redis_now_ms(&mut conn).await;
    assert!(
        repository
            .report_device_state(
                &app,
                session.id(),
                session.user_id(),
                update(Deferred, Unspecified, 7)
            )
            .await
            .unwrap()
    );
    let after = redis_now_ms(&mut conn).await;
    let raw: String = conn.hget(&key, field).await.unwrap();
    let json: serde_json::Value = serde_json::from_str(&raw).unwrap();
    assert_eq!(json["app_state"], "deferred");
    let deferred = stored(&mut conn, &key, field).await;
    assert_eq!(
        (deferred.app_state, deferred.attention, deferred.badge),
        (Deferred, Unspecified, 7)
    );
    assert!((before..=after).contains(&deferred.state_since_ms));
    repository
        .touch_connection(&app, session.id(), session.user_id())
        .await
        .unwrap();
    let touched = stored(&mut conn, &key, field).await;
    assert_eq!(
        (touched.app_state, touched.state_since_ms),
        (Deferred, deferred.state_since_ms)
    );

    // 会话不存在：不写任何东西。
    let missing = ConnectionId::new();
    assert!(
        !repository
            .report_device_state(
                &app,
                &missing,
                session.user_id(),
                update(Active, Unspecified, 0)
            )
            .await
            .unwrap()
    );
    assert!(
        !conn
            .hexists::<_, _, bool>(&key, missing.as_str())
            .await
            .unwrap()
    );

    // 同设备重连接替：旧会话已不在，新记录是新连接自己的初始状态。
    let replacement = connection_on(&app, "u:1", "phone", &gateway);
    let evicted = repository
        .admit_connection(&replacement, "phys-2", DeviceConflictStrategy::Coexist, 0)
        .await
        .unwrap();
    assert_eq!(evicted.len(), 1);
    assert!(
        !repository
            .report_device_state(
                &app,
                session.id(),
                session.user_id(),
                update(Active, Attentive, 1)
            )
            .await
            .unwrap()
    );
    let fresh = stored(&mut conn, &key, replacement.id().as_str()).await;
    assert_eq!((fresh.app_state, fresh.badge), (Active, 0));

    // 记录的应用与签名应用不符：拒绝，不改记录。
    let foreign_field = ConnectionId::new();
    let foreign = record("other-app", "tablet", "phys-x", 1);
    let _: () = conn
        .hset(
            &key,
            foreign_field.as_str(),
            serde_json::to_string(&foreign).unwrap(),
        )
        .await
        .unwrap();
    assert!(
        repository
            .report_device_state(
                &app,
                &foreign_field,
                session.user_id(),
                update(Parking, Idle, 2)
            )
            .await
            .is_err()
    );
    assert_eq!(
        stored(&mut conn, &key, foreign_field.as_str())
            .await
            .app_state,
        Active
    );

    let _: () = redis::pipe()
        .del(&key)
        .ignore()
        .del(RedisConversationRepository::app_sessions_key(&app))
        .ignore()
        .del(gateway_conns_key(&gateway))
        .ignore()
        .query_async(&mut conn)
        .await
        .unwrap();
}

/// 准入与断开在会话哈希的同一事务里维护 `gw:conns:{gateway_id}`：新连接进所在网关的集合，
/// 被挤掉（哪怕在另一台网关上，脚本会要求带上那台网关的键重试）与正常断开的连接移出集合。
/// Run with `FLARE_CORE_TEST_REDIS_URL` pointing at an isolated Redis instance.
#[tokio::test]
#[ignore = "requires FLARE_CORE_TEST_REDIS_URL"]
async fn admission_and_removal_maintain_the_gateway_connection_index() {
    let url = std::env::var("FLARE_CORE_TEST_REDIS_URL").expect("FLARE_CORE_TEST_REDIS_URL");
    let repository = test_repository(&url);
    let mut conn = ConnectionManager::new(redis::Client::open(url.as_str()).unwrap())
        .await
        .unwrap();
    let app = format!("gwidx-{}", &uuid::Uuid::new_v4().simple().to_string()[..12]);
    let gw_a = format!("{app}-gw-a");
    let gw_b = format!("{app}-gw-b");

    let first = connection_on(&app, "u:1", "phone", &gw_a);
    assert!(
        repository
            .admit_connection(&first, "phys-1", DeviceConflictStrategy::Coexist, 0)
            .await
            .unwrap()
            .is_empty()
    );
    let first_member = gateway_member(&app, "u:1", first.id().as_str());
    assert!(
        conn.sismember::<_, _, bool>(gateway_conns_key(&gw_a), &first_member)
            .await
            .unwrap()
    );

    // 同一设备从另一台网关重连：挤掉 gw-a 上的旧会话，旧成员移出 gw-a，新成员进 gw-b。
    let second = connection_on(&app, "u:1", "phone", &gw_b);
    let evicted = repository
        .admit_connection(&second, "phys-2", DeviceConflictStrategy::Coexist, 0)
        .await
        .unwrap();
    assert_eq!(evicted.len(), 1);
    assert_eq!(evicted[0].connection_id, "phys-1");
    assert!(
        !conn
            .sismember::<_, _, bool>(gateway_conns_key(&gw_a), &first_member)
            .await
            .unwrap()
    );
    let second_member = gateway_member(&app, "u:1", second.id().as_str());
    assert!(
        conn.sismember::<_, _, bool>(gateway_conns_key(&gw_b), &second_member)
            .await
            .unwrap()
    );

    // 正常断开：成员随会话一起移出。
    repository
        .remove_connection(&app, second.id(), second.user_id())
        .await
        .unwrap();
    assert!(
        !conn
            .exists::<_, bool>(gateway_conns_key(&gw_b))
            .await
            .unwrap()
    );

    let _: () = redis::pipe()
        .del(RedisConversationRepository::connection_key(&app, "u:1"))
        .ignore()
        .del(RedisConversationRepository::app_sessions_key(&app))
        .ignore()
        .del(gateway_conns_key(&gw_a))
        .ignore()
        .del(gateway_conns_key(&gw_b))
        .ignore()
        .query_async(&mut conn)
        .await
        .unwrap();
}

/// `(device_id, connection_id, cause)`，按连接 ID 排序（脚本遍历 HGETALL，顺序不定）。
fn causes(evicted: Vec<EvictedConnection>) -> Vec<(String, String, EvictionCause)> {
    let mut causes: Vec<_> = evicted
        .into_iter()
        .map(|e| (e.device_id, e.connection_id, e.cause))
        .collect();
    causes.sort_by(|a, b| a.1.cmp(&b.1));
    causes
}

fn cause(device: &str, physical: &str, cause: EvictionCause) -> (String, String, EvictionCause) {
    (device.to_string(), physical.to_string(), cause)
}

/// 准入脚本按记录报出挤掉的缘由：冲突策略挤掉的其他设备是 `device_conflict`（踢线原因
/// DEVICE_CONFLICT，客户端结束会话），同设备接替是 `replaced`，超出设备数上限是 `device_cap`。
/// Run with `FLARE_CORE_TEST_REDIS_URL` pointing at an isolated Redis instance.
#[tokio::test]
#[ignore = "requires FLARE_CORE_TEST_REDIS_URL"]
async fn admission_reports_why_each_connection_was_evicted() {
    use DeviceConflictStrategy::{Coexist, Exclusive, PlatformExclusive};
    use EvictionCause::{DeviceCap, DeviceConflict, Replaced};

    let url = std::env::var("FLARE_CORE_TEST_REDIS_URL").expect("FLARE_CORE_TEST_REDIS_URL");
    let client = redis::Client::open(url).unwrap();
    let mut conn = ConnectionManager::new(client).await.unwrap();
    let app = format!("w9k1-{}", &uuid::Uuid::new_v4().simple().to_string()[..20]);
    let key = RedisConversationRepository::connection_key(&app, "shared-user");
    let index = RedisConversationRepository::app_sessions_key(&app);
    let mut admit =
        async |item: RedisConnectionRecord, strategy: DeviceConflictStrategy, cap: u32| {
            causes(admit_with(&mut conn, &key, &index, &item, strategy, cap).await)
        };

    assert!(
        admit(record_on(&app, "pc-1", "pc", "p1", 1), PlatformExclusive, 0)
            .await
            .is_empty()
    );
    assert!(
        admit(
            record_on(&app, "ios-1", "ios", "i1", 2),
            PlatformExclusive,
            0
        )
        .await
        .is_empty()
    );
    // 同平台的另一台设备：旧 PC 是设备冲突，iOS 不受影响。
    assert_eq!(
        admit(record_on(&app, "pc-2", "pc", "p2", 3), PlatformExclusive, 0).await,
        vec![cause("pc-1", "p1", DeviceConflict)]
    );
    // 同一设备重连：接替，不是设备冲突。
    assert_eq!(
        admit(
            record_on(&app, "pc-2", "pc", "p2b", 4),
            PlatformExclusive,
            0
        )
        .await,
        vec![cause("pc-2", "p2", Replaced)]
    );
    // 互斥：其他设备一律是设备冲突，同设备仍是接替。
    assert_eq!(
        admit(record_on(&app, "pc-2", "pc", "p2c", 5), Exclusive, 0).await,
        vec![
            cause("ios-1", "i1", DeviceConflict),
            cause("pc-2", "p2b", Replaced),
        ]
    );
    // 共存 + 上限 2：第三台设备挤掉最早的一台，是超出上限，不是设备冲突。
    assert!(
        admit(record_on(&app, "web-1", "web", "w1", 6), Coexist, 2)
            .await
            .is_empty()
    );
    assert_eq!(
        admit(record_on(&app, "ios-2", "ios", "i2", 7), Coexist, 2).await,
        vec![cause("pc-2", "p2c", DeviceCap)]
    );
    // 平台互斥 + 上限：同平台的旧设备是设备冲突，腾出名额后不再按上限挤别的设备。
    assert_eq!(
        admit(
            record_on(&app, "web-2", "web", "w2", 8),
            PlatformExclusive,
            2
        )
        .await,
        vec![cause("web-1", "w1", DeviceConflict)]
    );

    let _: () = redis::pipe()
        .del(&key)
        .ignore()
        .del(&index)
        .ignore()
        .del(gateway_conns_key(&test_gateway(&app)))
        .ignore()
        .query_async(&mut conn)
        .await
        .unwrap();
}

/// Run with `FLARE_CORE_TEST_REDIS_URL` pointing at an isolated Redis instance.
#[tokio::test]
#[ignore = "requires FLARE_CORE_TEST_REDIS_URL"]
async fn admission_is_atomic_app_scoped_and_kicks_only_old_physical_connection() {
    let url = std::env::var("FLARE_CORE_TEST_REDIS_URL").expect("FLARE_CORE_TEST_REDIS_URL");
    let client = redis::Client::open(url).unwrap();
    let mut first = ConnectionManager::new(client.clone()).await.unwrap();
    let mut second = ConnectionManager::new(client).await.unwrap();
    let app = format!("sec07-{}", &uuid::Uuid::new_v4().simple().to_string()[..20]);
    let other = format!("sec07-{}", &uuid::Uuid::new_v4().simple().to_string()[..20]);
    let key = RedisConversationRepository::connection_key(&app, "shared-user");
    let index = RedisConversationRepository::app_sessions_key(&app);
    let other_key = RedisConversationRepository::connection_key(&other, "shared-user");
    let other_index = RedisConversationRepository::app_sessions_key(&other);

    assert!(
        admit(&mut first, &key, &index, &record(&app, "d1", "old", 1))
            .await
            .is_empty()
    );
    let evicted = admit(&mut first, &key, &index, &record(&app, "d1", "new", 2)).await;
    assert_eq!(evicted.len(), 1);
    assert_eq!(evicted[0].connection_id, "old");
    let records: HashMap<String, String> = first.hgetall(&key).await.unwrap();
    assert_eq!(records.len(), 1);
    assert!(
        records
            .values()
            .next()
            .unwrap()
            .contains("\"connection_id\":\"new\"")
    );

    let left_record = record(&app, "d2", "left", 3);
    let right_record = record(&app, "d3", "right", 3);
    let (left, right) = tokio::join!(
        admit(&mut first, &key, &index, &left_record),
        admit(&mut second, &key, &index, &right_record)
    );
    assert_eq!(left.len(), 1);
    assert_eq!(right.len(), 1);
    let records: HashMap<String, String> = first.hgetall(&key).await.unwrap();
    assert_eq!(
        records.len(),
        1,
        "concurrent logins must respect one-device cap"
    );

    assert!(
        admit(
            &mut second,
            &other_key,
            &other_index,
            &record(&other, "d1", "other", 4)
        )
        .await
        .is_empty()
    );
    let other_records: HashMap<String, String> = second.hgetall(&other_key).await.unwrap();
    assert_eq!(
        other_records.len(),
        1,
        "same user ID in another app is independent"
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
        .del(gateway_conns_key(&test_gateway(&app)))
        .ignore()
        .del(gateway_conns_key(&test_gateway(&other)))
        .ignore()
        .query_async(&mut first)
        .await
        .unwrap();
}

/// 连续调用不再每次新建 Redis 连接：第一次建立之后，`CLIENT LIST` 的连接数不随调用次数增长。
#[tokio::test]
#[ignore = "requires isolated FLARE_CORE_TEST_REDIS_URL"]
async fn repeated_calls_reuse_one_redis_connection() {
    let url = std::env::var("FLARE_CORE_TEST_REDIS_URL").unwrap();
    let mut probe = ConnectionManager::new(redis::Client::open(url.as_str()).unwrap())
        .await
        .unwrap();
    let repository = test_repository(&url);
    let clients = |list: String| list.lines().count();
    let _ = repository.connection().await.unwrap();
    let before: String = redis::cmd("CLIENT")
        .arg("LIST")
        .query_async(&mut probe)
        .await
        .unwrap();
    for _ in 0..50 {
        let _ = repository.connection().await.unwrap();
        let _ = repository.kick_connection().await.unwrap();
    }
    let after: String = redis::cmd("CLIENT")
        .arg("LIST")
        .query_async(&mut probe)
        .await
        .unwrap();
    assert_eq!(clients(after), clients(before));
}
