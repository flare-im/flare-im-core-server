use super::*;
use prost::Message as _;

use flare_im_core_service_kit::gateway::lease::{
    GatewayLeaseProbe, GatewayLeaseSource, LEASE_PROBE_CACHE_TTL,
};

struct DeadGateways(&'static [&'static str]);

#[async_trait]
impl GatewayLeaseSource for DeadGateways {
    async fn lookup(&self, gateway_id: &str) -> redis::RedisResult<(bool, bool)> {
        Ok((true, !self.0.contains(&gateway_id)))
    }
}

/// 没挂租约探针时一律可路由；挂上后租约缺失的网关不可路由。
#[tokio::test]
async fn routability_follows_the_lease_probe() {
    let router = GatewayRouter::new(Default::default());
    let delivery = GatewayRouterDelivery::new(router.clone());
    assert!(delivery.is_gateway_routable("gw-dead").await);

    router.attach_lease_probe(Arc::new(GatewayLeaseProbe::new(
        Arc::new(DeadGateways(&["gw-dead"])),
        LEASE_PROBE_CACHE_TTL,
    )));
    assert!(!delivery.is_gateway_routable("gw-dead").await);
    assert!(delivery.is_gateway_routable("gw-live").await);
}

#[test]
fn audience_replaces_user_ids_and_sets_device_filter() {
    let mut user_ids = vec!["u1".to_string(), "u2".to_string()];
    let mut options = Some(PushOptions {
        require_ack: true,
        ..Default::default()
    });
    apply_audience(
        &mut user_ids,
        &mut options,
        GatewayAudience {
            user_ids: vec!["u1".into()],
            device_ids: vec!["phone".into()],
        },
    );
    assert_eq!(user_ids, vec!["u1"]);
    let options = options.expect("options");
    assert!(options.require_ack);
    assert_eq!(options.device_ids, vec!["phone"]);
}

#[test]
fn ping_delivery_keeps_options_and_mode() {
    let options = PushOptions {
        expire_at_ms: 7,
        ..Default::default()
    };
    let request = conversation_request(ConversationDelivery {
        conversation_id: "c1".into(),
        options: PushOptionsBlob(options.encode_to_vec()),
        payload: ConversationPayload::Ping {
            max_conversation_seq: 9,
            delivery: EnvelopeDelivery::Ping,
            inline_events_truncated: false,
        },
    })
    .expect("request");
    assert_eq!(request.options.map(|o| o.expire_at_ms), Some(7));
    let Some(DeliverPayload::Ping(ping)) = request.payload else {
        panic!("expected ping");
    };
    assert_eq!(ping.max_conversation_seq, 9);
    assert_eq!(
        ping.delivery_mode,
        i32::from(EventEnvelopeDeliveryMode::Ping)
    );
}
