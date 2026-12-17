use super::*;
use redis::AsyncCommands;

fn device(user_id: &str, device_id: &str) -> RevocationScope {
    RevocationScope::Device {
        user_id: user_id.into(),
        device_id: device_id.into(),
    }
}
fn user(user_id: &str) -> RevocationScope {
    RevocationScope::User {
        user_id: user_id.into(),
    }
}
struct PrivateRedis {
    child: std::process::Child,
    directory: std::path::PathBuf,
}
impl Drop for PrivateRedis {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}
/// A throwaway Redis on a private socket, and a registry over it.
async fn private_registry() -> (PrivateRedis, redis::Client, RedisDeviceTokenRegistry) {
    let binary = std::env::var("FLARE_CORE_PUSH_TEST_REDIS_BIN").expect("explicit binary");
    let directory =
        std::path::Path::new("/tmp").join(format!("flare-push-binding-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&directory).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&directory, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    let socket = directory.join("redis.sock");
    let child = std::process::Command::new(binary)
        .args([
            "--port",
            "0",
            "--save",
            "",
            "--appendonly",
            "no",
            "--unixsocket",
        ])
        .arg(&socket)
        .args(["--unixsocketperm", "700"])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let guard = PrivateRedis { child, directory };
    for _ in 0..100 {
        if socket.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let client = redis::Client::open(format!("redis+unix://{}", socket.display())).unwrap();
    let registry = RedisDeviceTokenRegistry {
        client: client.clone(),
        key_prefix: "binding-test".into(),
    };
    (guard, client, registry)
}
/// Every binding attribute takes part in the attempt identity: retrying the same
/// registration is idempotent, changing any field under the same binding id conflicts.
#[test]
fn every_binding_attribute_is_part_of_the_registration_digest() {
    let base = DevicePushToken {
        app_id: "a".into(),
        user_id: "alice".into(),
        device_id: "device".into(),
        platform: "android".into(),
        provider: "fcm".into(),
        token: "token".into(),
        registration_id: "b".repeat(64),
        app_bundle: "com.example.app".into(),
        locale: "zh-CN".into(),
        time_zone: "Asia/Shanghai".into(),
        app_version: "1.0.0".into(),
        capabilities: vec!["dataMessages".into()],
        ..Default::default()
    };
    let digest = |token: &DevicePushToken| {
        registration_digest(&serde_json::to_string(token).unwrap(), "", 1)
    };
    assert_eq!(digest(&base), digest(&base.clone()));
    let changes: [fn(&mut DevicePushToken); 6] = [
        |t| t.app_bundle = "com.example.other".into(),
        |t| t.environment = "sandbox".into(),
        |t| t.locale = "en-US".into(),
        |t| t.time_zone = "Europe/Berlin".into(),
        |t| t.app_version = "1.0.1".into(),
        |t| t.capabilities.clear(),
    ];
    for change in changes {
        let mut changed = base.clone();
        change(&mut changed);
        assert_ne!(digest(&base), digest(&changed), "{changed:?}");
    }
    // An empty capability list is left out of the record: Redis's cjson would turn
    // an empty array into `{}` when the scripts re-encode the row.
    let mut bare = base.clone();
    bare.capabilities.clear();
    assert!(
        !serde_json::to_string(&bare)
            .unwrap()
            .contains("capabilities")
    );
}

#[tokio::test]
#[ignore = "explicit private Redis binary; never an installed registry"]
async fn conditional_binding_revoke_and_unknown_write_recovery() {
    let (_guard, client, registry) = private_registry().await;
    let deadline = chrono::Utc::now().timestamp_millis() + 60_000;
    let make = |owner: &str, secret: &str| DevicePushToken {
        app_id: "a".into(),
        user_id: owner.into(),
        device_id: "device".into(),
        platform: "ios".into(),
        provider: "apns".into(),
        token: "aabb".into(),
        registration_id: binding_id(secret).unwrap(),
        app_bundle: "com.example.app".into(),
        environment: "sandbox".into(),
        ..Default::default()
    };
    let secret_a = "a".repeat(64);
    let a = make("alice", &secret_a);
    assert!(registry.register(&a, "", deadline).await.is_ok());
    assert!(
        registry.register(&a, "", deadline).await.is_ok(),
        "same immutable request is idempotent"
    );
    let mut conflict = a.clone();
    conflict.token = "bbcc".into();
    assert_eq!(
        registry.register(&conflict, "", deadline).await,
        Err(BindingError::Conflict)
    );
    // A changed binding attribute is a different registration as well.
    let mut moved = a.clone();
    moved.environment = "production".into();
    assert_eq!(
        registry.register(&moved, "", deadline).await,
        Err(BindingError::Conflict)
    );
    // The owner's read-back stamps the row with Redis time; it starts unseen.
    let alice_rows = device_push_token_registry_key("binding-test", "a", "alice");
    let field = device_push_token_registry_field("apns", "device");
    let row = |raw: String| serde_json::from_str::<DevicePushToken>(&raw).unwrap();
    {
        let mut conn = client.get_multiplexed_tokio_connection().await.unwrap();
        let before = row(conn.hget(&alice_rows, &field).await.unwrap());
        assert_eq!(before.last_seen_ms, 0);
        assert_eq!(before.app_bundle, "com.example.app");
        assert!(before.capabilities.is_empty());
        // Another user's read-back of the same slot refreshes nothing.
        registry
            .inspect("a", "mallory", "apns", "device", "")
            .await
            .unwrap();
        let untouched = row(conn.hget(&alice_rows, &field).await.unwrap());
        assert_eq!(untouched.last_seen_ms, 0);
        let view = registry
            .inspect("a", "alice", "apns", "device", &a.registration_id)
            .await
            .unwrap();
        assert_eq!(view.state, "active");
        let seen = row(conn.hget(&alice_rows, &field).await.unwrap());
        assert!(seen.last_seen_ms >= seen.registered_at_ms);
        assert!(seen.last_seen_ms > 0);
        assert_eq!(
            DevicePushToken {
                last_seen_ms: 0,
                ..seen
            },
            before,
            "only the activity time changes"
        );
    }
    let secret_b = "b".repeat(64);
    let b = make("bob", &secret_b);
    assert!(
        registry
            .register(&b, &a.registration_id, deadline)
            .await
            .is_ok()
    );
    let mut conn = client.get_multiplexed_tokio_connection().await.unwrap();
    let old_count: usize = conn
        .hlen(device_push_token_registry_key("binding-test", "a", "alice"))
        .await
        .unwrap();
    assert_eq!(
        old_count, 0,
        "account switch atomically removes prior user's index"
    );
    registry.revoke(&secret_a).await.unwrap();
    assert_eq!(
        registry.register(&a, "", deadline).await,
        Err(BindingError::Revoked)
    );
    assert_eq!(
        registry
            .inspect("a", "bob", "apns", "device", &b.registration_id)
            .await
            .unwrap()
            .state,
        "active"
    );
    assert!(
        registry
            .inspect("a", "alice", "apns", "device", "")
            .await
            .unwrap()
            .current_binding_id
            .is_empty()
    );
    assert!(
        registry
            .inspect("other-app", "bob", "apns", "device", "")
            .await
            .unwrap()
            .version
            .is_empty()
    );
    let secret_c = "c".repeat(64);
    let c = make("bob", &secret_c);
    registry.revoke(&secret_c).await.unwrap();
    assert_eq!(
        registry.register(&c, &b.registration_id, deadline).await,
        Err(BindingError::Revoked),
        "revoke-before-late-PUT wins"
    );
    registry.revoke(&secret_b).await.unwrap();
    registry.revoke(&secret_b).await.unwrap();
    assert_eq!(
        registry
            .inspect("a", "bob", "apns", "device", &b.registration_id)
            .await
            .unwrap()
            .state,
        "revoked"
    );
    let d = make("bob", &"d".repeat(64));
    let e = make("bob", &"e".repeat(64));
    let (left, right) = tokio::join!(
        registry.register(&d, &b.registration_id, deadline),
        registry.register(&e, &b.registration_id, deadline)
    );
    assert_eq!(
        [left.is_ok(), right.is_ok()]
            .into_iter()
            .filter(|v| *v)
            .count(),
        1,
        "one conditional winner"
    );
    assert!(
        matches!(left, Ok(()) | Err(BindingError::Conflict))
            && matches!(right, Ok(()) | Err(BindingError::Conflict))
    );
    let winner = registry
        .inspect("a", "bob", "apns", "device", "")
        .await
        .unwrap();
    registry.revoke(&secret_b).await.unwrap();
    assert_eq!(
        registry
            .inspect("a", "bob", "apns", "device", "")
            .await
            .unwrap()
            .version,
        winner.version,
        "old logout cannot erase winner"
    );
    assert_eq!(
        registry
            .register(
                &c,
                &winner.version,
                chrono::Utc::now().timestamp_millis() - 1
            )
            .await,
        Err(BindingError::Invalid)
    );
    // Anonymous pre-PUT cancellations cannot allocate an unbounded authority.
    let index = "binding-test:unbound-revocations";
    let mut fill = redis::cmd("ZADD");
    fill.arg(index);
    for i in 0..4096 {
        fill.arg(chrono::Utc::now().timestamp_millis())
            .arg(format!("quota-{i}"));
    }
    let _: i64 = fill.query_async(&mut conn).await.unwrap();
    assert_eq!(
        registry.revoke(&"f".repeat(64)).await,
        Err(BindingError::Unavailable)
    );
    let unknown: bool = conn
        .exists(push_binding_command(
            "binding-test",
            &binding_id(&"f".repeat(64)).unwrap(),
        ))
        .await
        .unwrap();
    assert!(
        !unknown,
        "capacity failure is not an acknowledged tombstone"
    );
    let winner_secret = if left.is_ok() {
        "d".repeat(64)
    } else {
        "e".repeat(64)
    };
    registry.revoke(&winner_secret).await.unwrap();
}
#[tokio::test]
#[ignore = "explicit private Redis binary; never an installed registry"]
async fn server_revocation_by_device_by_user_and_by_registration_time() {
    let (_guard, client, registry) = private_registry().await;
    let mut conn = client.get_multiplexed_tokio_connection().await.unwrap();
    let deadline = chrono::Utc::now().timestamp_millis() + 60_000;
    let make = |owner: &str, device: &str, provider: &str, secret: char| DevicePushToken {
        app_id: "a".into(),
        user_id: owner.into(),
        device_id: device.into(),
        platform: "ios".into(),
        provider: provider.into(),
        token: "aabb".into(),
        registration_id: binding_id(&secret.to_string().repeat(64)).unwrap(),
        app_bundle: "com.example.app".into(),
        ..Default::default()
    };
    // alice: a tablet, then a phone bound on two providers; bob: one phone.
    let tablet = make("alice", "tablet", "apns", 'c');
    let phone_apns = make("alice", "phone", "apns", 'a');
    let phone_fcm = make("alice", "phone", "fcm", 'b');
    let bob = make("bob", "bob-phone", "apns", 'd');
    for token in [&tablet, &phone_apns, &phone_fcm, &bob] {
        registry.register(token, "", deadline).await.unwrap();
    }
    let alice_rows = device_push_token_registry_key("binding-test", "a", "alice");
    let mut phone_times = Vec::new();
    for provider in ["apns", "fcm"] {
        let row: String = conn
            .hget(
                &alice_rows,
                device_push_token_registry_field(provider, "phone"),
            )
            .await
            .unwrap();
        phone_times.push(
            serde_json::from_str::<DevicePushToken>(&row)
                .unwrap()
                .registered_at_ms,
        );
    }
    let first = *phone_times.iter().min().unwrap();
    let last = *phone_times.iter().max().unwrap();
    assert!(first > 0, "registration time comes from Redis");
    let far_future = last + 3_600_000;

    // Registered one millisecond after the revoking event: kept.
    assert_eq!(
        registry
            .revoke_bindings("a", &device("alice", "phone"), first - 1)
            .await
            .unwrap(),
        0,
        "registered after the revoking event"
    );
    assert_eq!(
        registry
            .revoke_bindings("other-app", &device("alice", "phone"), far_future)
            .await
            .unwrap(),
        0
    );
    // Registered exactly at the event time: revoked. Both providers of the phone go;
    // the tablet and another user are untouched.
    assert_eq!(
        registry
            .revoke_bindings("a", &device("alice", "phone"), last)
            .await
            .unwrap(),
        2
    );
    let left: Vec<String> = conn.hkeys(&alice_rows).await.unwrap();
    assert_eq!(
        left,
        vec![device_push_token_registry_field("apns", "tablet")]
    );
    let bob_rows: usize = conn
        .hlen(device_push_token_registry_key("binding-test", "a", "bob"))
        .await
        .unwrap();
    assert_eq!(bob_rows, 1);
    // Repeats find nothing.
    assert_eq!(
        registry
            .revoke_bindings("a", &device("alice", "phone"), far_future)
            .await
            .unwrap(),
        0
    );

    // Same state as a client revoke: the slot keeps its version but owns nothing, the
    // binding reads as revoked, the same binding cannot come back, a CAS on the kept
    // version can.
    let view = registry
        .inspect("a", "alice", "apns", "phone", &phone_apns.registration_id)
        .await
        .unwrap();
    assert_eq!(view.version, phone_apns.registration_id);
    assert!(view.current_binding_id.is_empty());
    assert_eq!(view.state, "revoked");
    assert_eq!(
        registry.register(&phone_apns, "", deadline).await,
        Err(BindingError::Revoked)
    );
    // Logging in again registers a new binding, strictly later on the Redis clock.
    tokio::time::sleep(Duration::from_millis(5)).await;
    let again = make("alice", "phone", "apns", 'e');
    registry
        .register(&again, &phone_apns.registration_id, deadline)
        .await
        .unwrap();
    // It survives the late revocation of everything the user had at the event time.
    assert_eq!(
        registry
            .revoke_bindings("a", &user("alice"), last)
            .await
            .unwrap(),
        1,
        "only the tablet is that old"
    );
    assert_eq!(
        registry
            .inspect("a", "alice", "apns", "phone", &again.registration_id)
            .await
            .unwrap()
            .state,
        "active"
    );
    // Empty device: every remaining device of the user.
    assert_eq!(
        registry
            .revoke_bindings("a", &user("alice"), far_future)
            .await
            .unwrap(),
        1
    );
    let alice_left: usize = conn.hlen(&alice_rows).await.unwrap();
    assert_eq!(alice_left, 0);
    assert_eq!(
        registry
            .revoke_bindings("a", &user("alice"), far_future)
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        registry.revoke_bindings("a", &user("alice"), 0).await,
        Err(BindingError::Invalid)
    );
    // A client revoke of a binding the server already revoked is still accepted.
    registry.revoke(&"a".repeat(64)).await.unwrap();
}
/// I3: an identity session takes its bindings whenever they were registered and on
/// any device, online or parked; a binding without a session falls back to the
/// registration time. An app-wide revocation reaches every user's registry through
/// the app index, never another app, and empties the index as it goes.
#[tokio::test]
#[ignore = "explicit private Redis binary; never an installed registry"]
async fn server_revocation_by_identity_session_and_by_app() {
    let (_guard, client, registry) = private_registry().await;
    let mut conn = client.get_multiplexed_tokio_connection().await.unwrap();
    let deadline = chrono::Utc::now().timestamp_millis() + 60_000;
    let (s1, s2) = (
        uuid::Uuid::new_v4().to_string(),
        uuid::Uuid::new_v4().to_string(),
    );
    let make = |app: &str, owner: &str, device: &str, sid: &str, secret: char| DevicePushToken {
        app_id: app.into(),
        user_id: owner.into(),
        device_id: device.into(),
        platform: "ios".into(),
        provider: "apns".into(),
        token: "aabb".into(),
        registration_id: binding_id(&secret.to_string().repeat(64)).unwrap(),
        app_bundle: "com.example.app".into(),
        identity_session_id: sid.into(),
        ..Default::default()
    };
    let phone = make("a", "alice", "phone", &s1, 'a');
    let tablet = make("a", "alice", "tablet", &s2, 'b');
    let legacy = make("a", "alice", "legacy", "", 'c');
    let bob = make("a", "bob", "bob-phone", &s1, 'd');
    let carol = make("other", "carol", "carol-phone", "", 'e');
    for token in [&phone, &tablet, &legacy, &bob, &carol] {
        registry.register(token, "", deadline).await.unwrap();
    }
    let alice_rows = device_push_token_registry_key("binding-test", "a", "alice");
    let row: String = conn
        .hget(
            &alice_rows,
            device_push_token_registry_field("apns", "phone"),
        )
        .await
        .unwrap();
    assert_eq!(
        serde_json::from_str::<DevicePushToken>(&row)
            .unwrap()
            .identity_session_id,
        s1,
        "the binding keeps the session it was registered under"
    );
    let sessions = |ids: &[&String]| RevocationScope::IdentitySessions {
        user_id: "alice".into(),
        session_ids: ids.iter().map(|id| id.to_string()).collect(),
    };

    // A bound older than every registration: only the row of the revoked session goes,
    // not the session-less row, not another session, not another user on the same session.
    assert_eq!(
        registry.revoke_bindings("a", &sessions(&[&s1]), 1).await,
        Ok(1)
    );
    let left: Vec<String> = conn.hkeys(&alice_rows).await.unwrap();
    assert_eq!(left.len(), 2);
    assert!(!left.contains(&device_push_token_registry_field("apns", "phone")));
    assert_eq!(
        registry
            .inspect("a", "alice", "apns", "phone", &phone.registration_id)
            .await
            .unwrap()
            .state,
        "revoked"
    );
    // A later bound also takes the session-less row registered before it.
    let far_future = chrono::Utc::now().timestamp_millis() + 3_600_000;
    assert_eq!(
        registry
            .revoke_bindings("a", &sessions(&[&s1]), far_future)
            .await,
        Ok(1)
    );
    let left: Vec<String> = conn.hkeys(&alice_rows).await.unwrap();
    assert_eq!(
        left,
        vec![device_push_token_registry_field("apns", "tablet")]
    );

    // App scope: tablet and bob go; the other app does not.
    let index = push_binding_app_index("binding-test", "a");
    assert_eq!(
        registry
            .revoke_bindings("a", &RevocationScope::App, far_future)
            .await,
        Ok(2)
    );
    for owner in ["alice", "bob"] {
        let rows: usize = conn
            .hlen(device_push_token_registry_key("binding-test", "a", owner))
            .await
            .unwrap();
        assert_eq!(rows, 0, "{owner}");
    }
    let carol_rows: usize = conn
        .hlen(device_push_token_registry_key(
            "binding-test",
            "other",
            "carol",
        ))
        .await
        .unwrap();
    assert_eq!(carol_rows, 1);
    let indexed: usize = conn.scard(&index).await.unwrap();
    assert_eq!(indexed, 0, "emptied registries leave the app index");
    assert_eq!(
        registry
            .revoke_bindings("a", &RevocationScope::App, far_future)
            .await,
        Ok(0)
    );
    // A binding registered after the app was revoked survives a late repeat.
    let app_revoked_at = chrono::Utc::now().timestamp_millis();
    tokio::time::sleep(Duration::from_millis(5)).await;
    let again = make("a", "bob", "bob-phone", &s1, 'f');
    registry
        .register(&again, &bob.registration_id, deadline)
        .await
        .unwrap();
    let indexed: usize = conn.scard(&index).await.unwrap();
    assert_eq!(indexed, 1, "a new registration rejoins the app index");
    assert_eq!(
        registry
            .revoke_bindings("a", &RevocationScope::App, app_revoked_at)
            .await,
        Ok(0)
    );
}

/// Test pushes list a user's devices: only this app's and user's rows, one per device, never a token.
#[test]
fn bound_devices_are_this_users_unique_devices() {
    let row = |app: &str, user: &str, provider: &str, device: &str| {
        serde_json::to_string(&DevicePushToken {
            app_id: app.into(),
            user_id: user.into(),
            device_id: device.into(),
            provider: provider.into(),
            token: format!("{provider}-secret-token"),
            registration_id: "generation".into(),
            ..Default::default()
        })
        .unwrap()
    };
    let rows = vec![
        row("app-1", "u-1", "getui", "phone"),
        row("app-1", "u-1", "fcm", "phone"),
        row("app-1", "u-1", "apns", "ipad"),
        row("app-2", "u-1", "apns", "other-app"),
        row("app-1", "u-2", "apns", "other-user"),
        "not json".to_string(),
    ];
    let devices = bound_devices_of("app-1", "u-1", &rows);
    assert_eq!(
        devices,
        vec![
            BoundDevice {
                device_id: "ipad".into(),
                provider: "apns".into()
            },
            BoundDevice {
                device_id: "phone".into(),
                provider: "getui".into()
            },
        ]
    );
    assert!(!format!("{devices:?}").contains("secret"));
}

/// Against a private Redis: a test push lists the user's devices through HVALS, the rate limit
/// lets six tests a minute through and refuses the seventh per app, and health buckets written in
/// the worker's layout read back per provider and hour.
#[tokio::test]
#[ignore = "explicit private Redis binary; never an installed registry"]
async fn test_push_listing_rate_limit_and_health_read_a_real_redis() {
    use crate::domain::aggregate::test_push::TestPushError;
    use crate::domain::ports::{DeviceBindingDirectory, PushHealthReader, TestPushRateLimiter};
    use crate::infrastructure::adapters::{PushHealthStore, TestPushRateRedis};
    use flare_im_core_contracts::push_health::{HealthCounts, health_key};
    use flare_im_core_service_kit::redis_connection::{
        RedisConnectionLimits, SharedRedisConnection,
    };

    let (_guard, client, registry) = private_registry().await;
    let mut conn = client.get_multiplexed_tokio_connection().await.unwrap();
    let key = device_push_token_registry_key("binding-test", "app-1", "u-1");
    let row = DevicePushToken {
        app_id: "app-1".into(),
        user_id: "u-1".into(),
        device_id: "phone".into(),
        provider: "apns".into(),
        token: "secret-token".into(),
        ..Default::default()
    };
    let _: () = conn
        .hset(&key, "apns:phone", serde_json::to_string(&row).unwrap())
        .await
        .unwrap();
    let devices = registry.bound_devices("app-1", "u-1").await.unwrap();
    assert_eq!(devices.len(), 1);
    assert_eq!(devices[0].device_id, "phone");
    assert!(
        registry
            .bound_devices("app-2", "u-1")
            .await
            .unwrap()
            .is_empty()
    );

    let shared = std::sync::Arc::new(SharedRedisConnection::new(
        client.clone(),
        RedisConnectionLimits::default(),
    ));
    let limiter = TestPushRateRedis::new(shared.clone());
    for _ in 0..6 {
        limiter.admit("app-1").await.unwrap();
    }
    assert_eq!(
        limiter.admit("app-1").await,
        Err(TestPushError::RateLimited)
    );
    limiter.admit("app-2").await.unwrap();

    let _: () = redis::cmd("HSET")
        .arg(health_key("app-1", "fcm", "2024111208"))
        .arg(&[
            "ok",
            "4",
            "fail",
            "2",
            "dead",
            "1",
            "last_code",
            "UNREGISTERED",
            "last_at",
            "77",
        ])
        .query_async(&mut conn)
        .await
        .unwrap();
    let store = PushHealthStore::new(shared);
    let hours = vec!["2024111208".to_string(), "2024111207".to_string()];
    let buckets = store
        .buckets("app-1", &["apns", "fcm"], &hours)
        .await
        .unwrap();
    assert_eq!(buckets.len(), 2);
    assert!(
        buckets[0]
            .iter()
            .all(|bucket| bucket.counts == HealthCounts::default())
    );
    assert_eq!(
        buckets[1][0].counts,
        HealthCounts {
            success: 4,
            failure: 2,
            dead_tokens: 1
        }
    );
    assert_eq!(buckets[1][0].last_code.as_deref(), Some("UNREGISTERED"));
    assert_eq!(buckets[1][1].counts, HealthCounts::default());
}
