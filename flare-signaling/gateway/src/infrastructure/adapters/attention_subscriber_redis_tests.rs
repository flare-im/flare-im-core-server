use std::collections::HashMap;

use flare_im_transport::protocol::SerializationFormat;
use flare_im_transport::protocol::flare::core::commands::{command, system_command};
use flare_im_transport::server::connection::ConnectionRegistry;
use flare_im_transport::transport::connection::Connection;
use flare_im_transport::{
    CompressionAlgorithm, DeviceDescriptor, DevicePlatform, EncryptionAlgorithm, MessageParser,
};

use super::*;

type Sent = Arc<std::sync::Mutex<Vec<Vec<u8>>>>;

/// 记下写出的每一帧。
struct Recording {
    sent: Sent,
    last_active: flare_im_transport::platform::MonotonicInstant,
}

#[async_trait::async_trait]
impl Connection for Recording {
    fn add_observer(&mut self, _: flare_im_transport::transport::events::ArcObserver) {}

    fn remove_observer(&mut self, _: flare_im_transport::transport::events::ArcObserver) {}

    async fn send(&mut self, data: &[u8]) -> flare_im_transport::error::Result<()> {
        self.sent.lock().unwrap().push(data.to_vec());
        Ok(())
    }

    async fn close(&mut self) -> flare_im_transport::error::Result<()> {
        Ok(())
    }

    fn last_active_time(&self) -> flare_im_transport::platform::MonotonicInstant {
        self.last_active
    }

    fn update_active_time(&mut self) {
        self.last_active = flare_im_transport::platform::monotonic_now();
    }
}

fn json() -> MessageParser {
    MessageParser::new(
        SerializationFormat::Json,
        CompressionAlgorithm::None,
        EncryptionAlgorithm::None,
    )
}

/// 一条已认证、协商完成、JSON 编码的连接。
async fn connected(
    manager: &ConnectionRegistry,
    connection_id: &str,
    app_id: &str,
    user_id: &str,
    device_id: &str,
) -> Sent {
    let sent = Sent::default();
    let device = DeviceDescriptor::new(device_id.to_string(), DevicePlatform::Web);
    manager
        .add_connection(
            connection_id.into(),
            Box::new(Recording {
                sent: sent.clone(),
                last_active: flare_im_transport::platform::monotonic_now(),
            }),
            Some(user_id.into()),
            true,
        )
        .unwrap();
    manager
        .update_connection_negotiation(
            connection_id,
            Some(device.clone()),
            SerializationFormat::Json,
            CompressionAlgorithm::None,
            EncryptionAlgorithm::None,
            Some(user_id.into()),
            Some(HashMap::from([("app_id".into(), app_id.into())])),
        )
        .unwrap();
    manager
        .update_connection_negotiation_with_pipeline(
            connection_id,
            Some(device),
            SerializationFormat::Json,
            CompressionAlgorithm::None,
            EncryptionAlgorithm::None,
            Some(user_id.into()),
            json(),
            None,
        )
        .unwrap();
    ConnectionRegistryPort::set_connection_authenticated(
        manager,
        connection_id,
        Some(user_id.into()),
    )
    .await
    .unwrap();
    sent
}

/// 写出的前 `count` 帧里的 `DeviceStateAck`；必须是 DEVICE_STATE_ACK 系统命令。写队列异步落到
/// 连接上，所以先等它写够。
async fn acks(sent: &Sent, count: usize) -> Vec<DeviceStateAck> {
    tokio::time::timeout(Duration::from_secs(2), async {
        while sent.lock().unwrap().len() < count {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("frames written");
    sent.lock()
        .unwrap()
        .iter()
        .map(|data| {
            let frame = json().parse(data).expect("JSON frame");
            let Some(command::Type::System(system)) = frame.command.and_then(|c| c.r#type) else {
                panic!("system command expected");
            };
            assert_eq!(system.r#type, system_command::Type::DeviceStateAck as i32);
            DeviceStateAck::decode(system.data.as_slice()).expect("DeviceStateAck")
        })
        .collect()
}

fn signal(app_id: &str, user_id: &str, attentive: &[&str]) -> DeviceAttention {
    DeviceAttention {
        app_id: app_id.into(),
        user_id: user_id.into(),
        attentive_devices: attentive.iter().map(|d| d.to_string()).collect(),
    }
}

/// 这个用户在本节点的每条连接各收到一帧：在用的设备自己不算，别的连接看到「有别的设备在用」；
/// 别的应用里同名的用户、别的用户收不到。
#[tokio::test]
async fn each_connection_of_the_user_learns_whether_another_device_is_attentive() {
    let manager = ConnectionRegistry::new();
    let desk = connected(&manager, "c-desk", "app-a", "u1", "desk").await;
    let phone = connected(&manager, "c-phone", "app-a", "u1", "phone").await;
    let other_app = connected(&manager, "c-b", "app-b", "u1", "phone").await;
    let other_user = connected(&manager, "c-u2", "app-a", "u2", "phone").await;

    assert_eq!(
        forward(&manager, &signal("app-a", "u1", &["desk"])).await,
        2
    );

    let desk_acks = acks(&desk, 1).await;
    let phone_acks = acks(&phone, 1).await;
    assert_eq!(desk_acks.len(), 1);
    assert!(!desk_acks[0].other_device_attentive);
    assert_eq!(desk_acks[0].state, DeviceAppState::Unspecified as i32);
    assert_eq!(phone_acks.len(), 1);
    assert!(phone_acks[0].other_device_attentive);
    assert_eq!(phone_acks[0].state, DeviceAppState::Unspecified as i32);
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(other_app.lock().unwrap().is_empty());
    assert!(other_user.lock().unwrap().is_empty());

    // 电脑空闲了：没有设备在用，手机收到 false。
    forward(&manager, &signal("app-a", "u1", &[])).await;
    assert!(!acks(&phone, 2).await[1].other_device_attentive);
}

#[test]
fn only_a_scoped_signal_is_accepted() {
    let valid = serde_json::to_string(&signal("app-a", "u1", &["desk"])).unwrap();
    assert_eq!(parse_signal(&valid), Some(signal("app-a", "u1", &["desk"])));
    for rejected in [
        serde_json::to_string(&signal("", "u1", &[])).unwrap(),
        serde_json::to_string(&signal("app-a", " ", &[])).unwrap(),
        r#"{"user_id":"u1","attentive_devices":[]}"#.to_string(),
        "x".repeat(MAX_DEVICE_ATTENTION_BYTES + 1),
    ] {
        assert_eq!(parse_signal(&rejected), None, "{rejected}");
    }
}
