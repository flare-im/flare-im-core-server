//! App config notices: subscribe to Redis `{namespace}:notice` (next to the kick channel
//! `{namespace}:kick`) and forward each notice to this node's authenticated connections of its
//! app, or of every app for `*`, as `DataPacket.app_notice`
//! (`flare_im_core_service_kit::app_notice`).
//!
//! Capability publishes a notice once per version of an app's topic. Forwarding is best effort
//! with bounded concurrency: a client that misses one re-reads on reconnect and when it returns to
//! the foreground. The packet tells clients how long to spread their re-reads over, from the number
//! of connections this node writes it to and the re-read rate one node may cause, so the read side
//! sees about `nodes x rate` requests per second whatever the app's size. Scanning the node's
//! connections is O(connections on this node), acceptable for configuration changes.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use flare_im_core_contracts::domain::app::is_valid_app_id;
use flare_im_core_service_kit::app_notice::{
    ALL_APPS, MAX_APP_NOTICE_BYTES, AppNotice, notice_channel, spread_ms, valid_topic,
};
use flare_im_transport::server::connection::ConnectionRegistryPort;
use futures::StreamExt;
use prost::Message as _;
use tokio::sync::Semaphore;
use tracing::{debug, info, warn};

use crate::domain::ports::IPushPort;
use crate::infrastructure::adapters::build_floor_evictor::BuildFloorEvictor;

/// Notices forwarded at the same time; the subscription loop waits for a slot past it.
const MAX_CONCURRENT_NOTICES: usize = 8;
/// Connections per downlink fan-out call.
const CONNECTION_CHUNK: usize = 500;
/// Fan-out calls of one notice in flight.
const CHUNK_CONCURRENCY: usize = 4;
/// Re-reads per second one node may cause: `FLARE_CORE_NOTICE_REFRESH_RPS_PER_NODE`.
pub const DEFAULT_REFRESH_RPS_PER_NODE: u32 = 500;

/// The re-read rate of this node, from `FLARE_CORE_NOTICE_REFRESH_RPS_PER_NODE`.
pub fn refresh_rps_per_node_from_env() -> u32 {
    std::env::var("FLARE_CORE_NOTICE_REFRESH_RPS_PER_NODE")
        .ok()
        .and_then(|value| value.trim().parse::<u32>().ok())
        .filter(|rate| *rate > 0)
        .unwrap_or(DEFAULT_REFRESH_RPS_PER_NODE)
}

/// Start the background subscription (best effort, reconnects after a failure).
pub fn spawn_notice_subscriber(
    redis_url: String,
    namespace: String,
    connection_manager: Arc<dyn ConnectionRegistryPort>,
    push_port: Arc<dyn IPushPort>,
    refresh_rps_per_node: u32,
    evictor: Option<Arc<BuildFloorEvictor>>,
) {
    let channel = notice_channel(&namespace);
    let forwarder = Arc::new(NoticeForwarder {
        connection_manager,
        push_port,
        refresh_rps_per_node,
        evictor,
    });
    let permits = Arc::new(Semaphore::new(MAX_CONCURRENT_NOTICES));
    tokio::spawn(async move {
        loop {
            if let Err(err) = run_subscriber(&redis_url, &channel, &forwarder, &permits).await {
                warn!(%err, channel = %channel, "notice subscriber error; reconnecting in 3s");
            }
            tokio::time::sleep(Duration::from_secs(3)).await;
        }
    });
    info!("app notice subscriber spawned");
}

async fn run_subscriber(
    redis_url: &str,
    channel: &str,
    forwarder: &Arc<NoticeForwarder>,
    permits: &Arc<Semaphore>,
) -> flare_im_server_runtime::error::Result<()> {
    let client = redis::Client::open(redis_url)?;
    let mut pubsub = client.get_async_pubsub().await?;
    pubsub.subscribe(channel).await?;
    info!(channel = %channel, "subscribed to app notice channel");
    let mut stream = pubsub.on_message();
    while let Some(msg) = stream.next().await {
        let Ok(payload) = msg.get_payload::<String>() else {
            warn!("bad app notice payload; ignoring");
            continue;
        };
        let Some(notice) = parse_notice(&payload) else {
            warn!("malformed app notice ignored");
            continue;
        };
        let Ok(permit) = permits.clone().acquire_owned().await else {
            continue;
        };
        let forwarder = forwarder.clone();
        tokio::spawn(async move {
            let _permit = permit;
            forwarder.forward(&notice).await;
        });
    }
    Ok(())
}

/// A notice of a canonical app (or `*`), a valid topic and a version above zero.
fn parse_notice(payload: &str) -> Option<AppNotice> {
    if payload.len() > MAX_APP_NOTICE_BYTES {
        return None;
    }
    let notice: AppNotice = serde_json::from_str(payload).ok()?;
    let app_ok = notice.app_wide()
        || (is_valid_app_id(&notice.app_id)
            && flare_im_core_contracts::app::normalize_app_id(&notice.app_id)
                == notice.app_id);
    (app_ok && valid_topic(&notice.topic) && notice.version().is_some()).then_some(notice)
}

struct NoticeForwarder {
    connection_manager: Arc<dyn ConnectionRegistryPort>,
    push_port: Arc<dyn IPushPort>,
    refresh_rps_per_node: u32,
    /// `flare.access` / `flare.release` mean the app's `client_policy` changed: its connections
    /// below a raised build floor are closed (see `build_floor_evictor`).
    evictor: Option<Arc<BuildFloorEvictor>>,
}

impl NoticeForwarder {
    /// This node's authenticated connections of `app_id` (every app for `*`), by app.
    async fn connections(&self, app_id: &str) -> BTreeMap<String, Vec<String>> {
        let mut targets: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for connection_id in self.connection_manager.list_connections().await {
            let Some((_, info)) = self.connection_manager.get_connection(&connection_id).await
            else {
                continue;
            };
            let Some(app) = info.metadata.get("app_id") else {
                continue;
            };
            if info.authenticated && (app_id == ALL_APPS || app == app_id) {
                targets
                    .entry(app.clone())
                    .or_default()
                    .push(connection_id);
            }
        }
        targets
    }

    /// Write `notice` to its connections on this node; returns how many took it.
    async fn forward(&self, notice: &AppNotice) -> usize {
        if let Some(evictor) = &self.evictor {
            evictor.on_notice(&notice.app_id, &notice.topic);
        }
        let targets = self.connections(&notice.app_id).await;
        let connections: usize = targets.values().map(Vec::len).sum();
        if connections == 0 {
            return 0;
        }
        let spread = spread_ms(connections, self.refresh_rps_per_node);
        let Some(packet) = notice.downlink(spread) else {
            return 0;
        };
        let payload = packet.encode_to_vec();
        let payload_type = flare_im_transport::protocol::payload_command::Type::Data as i32;
        let chunks: Vec<(String, Vec<String>)> = targets
            .iter()
            .flat_map(|(app, ids)| {
                ids.chunks(CONNECTION_CHUNK)
                    .map(|chunk| (app.clone(), chunk.to_vec()))
            })
            .collect();
        let delivered = futures::stream::iter(chunks)
            .map(|(app, chunk)| {
                let (payload, push_port) = (payload.clone(), self.push_port.clone());
                async move {
                    let ctx: flare_im_core_contracts::Ctx =
                        Arc::new(flare_im_server_runtime::Context::root().with_app_id(&app));
                    match push_port
                        .push_payload_to_connections(&ctx, &chunk, payload_type, payload)
                        .await
                    {
                        Ok((ok, _)) => ok.max(0) as usize,
                        Err(error) => {
                            debug!(%error, "app notice fan-out failed for a chunk");
                            0
                        }
                    }
                }
            })
            .buffer_unordered(CHUNK_CONCURRENCY)
            .fold(0usize, |sum, ok| async move { sum + ok })
            .await;
        info!(
            app_id = %notice.app_id,
            topic = %notice.topic,
            connections,
            delivered,
            spread_ms = spread,
            "app notice forwarded to local connections"
        );
        delivered
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flare_im_core_contracts::Ctx;
    use flare_im_transport::transport::connection::Connection;
    use flare_proto::common::{DataPacket, data_packet};
    use std::collections::HashMap;
    use std::sync::Mutex;

    struct Silent {
        last_active: flare_im_transport::platform::MonotonicInstant,
    }

    #[async_trait::async_trait]
    impl Connection for Silent {
        fn add_observer(&mut self, _: flare_im_transport::transport::events::ArcObserver) {}
        fn remove_observer(&mut self, _: flare_im_transport::transport::events::ArcObserver) {}
        async fn send(&mut self, _: &[u8]) -> flare_im_transport::error::Result<()> {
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

    async fn connect(
        manager: &flare_im_transport::server::connection::ConnectionRegistry,
        connection_id: &str,
        app_id: &str,
        authenticated: bool,
    ) {
        manager
            .add_connection(
                connection_id.into(),
                Box::new(Silent {
                    last_active: flare_im_transport::platform::monotonic_now(),
                }),
                Some("u1".into()),
                true,
            )
            .unwrap();
        manager
            .update_connection_negotiation(
                connection_id,
                None,
                flare_im_transport::protocol::SerializationFormat::Json,
                flare_im_transport::CompressionAlgorithm::None,
                flare_im_transport::EncryptionAlgorithm::None,
                Some("u1".into()),
                Some(HashMap::from([("app_id".into(), app_id.into())])),
            )
            .unwrap();
        if authenticated {
            ConnectionRegistryPort::set_connection_authenticated(
                manager,
                connection_id,
                Some("u1".into()),
            )
            .await
            .unwrap();
        }
    }

    /// One fan-out call: the context's app, the connections, the payload type and bytes.
    type FanOut = (Option<String>, Vec<String>, i32, Vec<u8>);

    /// Records each fan-out call.
    #[derive(Default)]
    struct Recorder(Mutex<Vec<FanOut>>);

    #[async_trait::async_trait]
    impl IPushPort for Recorder {
        async fn push_message_to_user(
            &self,
            _: &Ctx,
            _: &str,
            _: Vec<u8>,
        ) -> flare_im_server_runtime::error::Result<()> {
            Ok(())
        }
        async fn push_message_to_connection(
            &self,
            _: &Ctx,
            _: &str,
            _: Vec<u8>,
        ) -> flare_im_server_runtime::error::Result<()> {
            Ok(())
        }
        async fn push_payload_to_connection(
            &self,
            _: &Ctx,
            _: &str,
            _: i32,
            _: Vec<u8>,
        ) -> flare_im_server_runtime::error::Result<()> {
            Ok(())
        }
        async fn push_payload_to_user(
            &self,
            _: &Ctx,
            _: &str,
            _: i32,
            _: Vec<u8>,
        ) -> flare_im_server_runtime::error::Result<()> {
            Ok(())
        }
        async fn push_payload_to_connections(
            &self,
            tx: &Ctx,
            connection_ids: &[String],
            payload_type: i32,
            payload: Vec<u8>,
        ) -> flare_im_server_runtime::error::Result<(i32, i32)> {
            let mut ids = connection_ids.to_vec();
            ids.sort();
            self.0.lock().unwrap().push((
                tx.app_id().map(str::to_owned),
                ids,
                payload_type,
                payload,
            ));
            Ok((connection_ids.len() as i32, 0))
        }
    }

    #[test]
    fn only_well_formed_notices_of_a_canonical_app_or_every_app_are_forwarded() {
        let notice =
            parse_notice(r#"{"appId":"app-a","topic":"im.features","version":"7"}"#).unwrap();
        assert_eq!(notice.app_id, "app-a");
        assert_eq!(notice.version(), Some(7));
        assert!(
            parse_notice(r#"{"appId":"*","topic":"flare.plugin.catalog","version":"1"}"#)
                .unwrap()
                .app_wide()
        );
        for bad in [
            r#"{"appId":"app-a","topic":"im","version":"7"}"#,
            r#"{"appId":"","topic":"im.features","version":"7"}"#,
            r#"{"appId":" app-a","topic":"im.features","version":"7"}"#,
            r#"{"appId":"app-a","topic":"im.features","version":"v7"}"#,
            r#"{"appId":"app-a","topic":"im.features","version":"0"}"#,
            r#"{"appId":"app-a","topic":"im.features"}"#,
            r#"{"appId":"app-a","kind":"plugin.catalog.changed","version":"7"}"#,
            "app-a",
        ] {
            assert!(parse_notice(bad).is_none(), "{bad}");
        }
        let oversized = format!(
            r#"{{"appId":"app-a","topic":"im.features","version":"7","x":"{}"}}"#,
            "x".repeat(MAX_APP_NOTICE_BYTES)
        );
        assert!(parse_notice(&oversized).is_none());
    }

    fn forwarder(
        manager: &Arc<flare_im_transport::server::connection::ConnectionRegistry>,
        recorder: &Arc<Recorder>,
    ) -> NoticeForwarder {
        NoticeForwarder {
            connection_manager: manager.clone() as Arc<dyn ConnectionRegistryPort>,
            push_port: recorder.clone(),
            refresh_rps_per_node: DEFAULT_REFRESH_RPS_PER_NODE,
            evictor: None,
        }
    }

    fn sent_notice(payload: &[u8]) -> flare_proto::common::AppNotice {
        match DataPacket::decode(payload).unwrap().payload {
            Some(data_packet::Payload::AppNotice(notice)) => notice,
            other => panic!("expected an app notice, got {other:?}"),
        }
    }

    /// The packet reaches the authenticated connections of the notice's app only.
    #[tokio::test]
    async fn a_notice_reaches_the_authenticated_connections_of_its_app_only() {
        let manager = Arc::new(flare_im_transport::server::connection::ConnectionRegistry::new());
        connect(&manager, "a-1", "app-a", true).await;
        connect(&manager, "a-2", "app-a", true).await;
        connect(&manager, "a-anonymous", "app-a", false).await;
        connect(&manager, "b-1", "app-b", true).await;
        let recorder = Arc::new(Recorder::default());
        let forwarder = forwarder(&manager, &recorder);
        let notice =
            parse_notice(r#"{"appId":"app-a","topic":"im.features","version":"7"}"#).unwrap();
        assert_eq!(forwarder.forward(&notice).await, 2);

        let calls = recorder.0.lock().unwrap().clone();
        assert_eq!(calls.len(), 1);
        let (ctx_app, ids, payload_type, payload) = &calls[0];
        assert_eq!(ctx_app.as_deref(), Some("app-a"));
        assert_eq!(ids, &vec!["a-1".to_string(), "a-2".to_string()]);
        assert_eq!(
            *payload_type,
            flare_im_transport::protocol::payload_command::Type::Data as i32
        );
        let sent = sent_notice(payload);
        assert_eq!(
            (
                sent.topic.as_str(),
                sent.version,
                sent.spread_ms,
                sent.app_wide
            ),
            ("im.features", 7, 3_000, false)
        );

        // An app with no connection here: nothing is sent.
        let notice =
            parse_notice(r#"{"appId":"app-c","topic":"im.features","version":"1"}"#).unwrap();
        assert_eq!(forwarder.forward(&notice).await, 0);
        assert_eq!(recorder.0.lock().unwrap().len(), 1);
    }

    /// The access and release topics are Core's own and travel like any other notice: the serial
    /// or generation as the version, with the spread the gateway computes for this node.
    #[tokio::test]
    async fn access_and_release_notices_carry_their_watermark_and_spread() {
        let manager = Arc::new(flare_im_transport::server::connection::ConnectionRegistry::new());
        connect(&manager, "a-1", "app-a", true).await;
        let recorder = Arc::new(Recorder::default());
        let forwarder = forwarder(&manager, &recorder);
        for (topic, version) in [
            (flare_im_core_service_kit::app_notice::ACCESS_TOPIC, 42),
            (flare_im_core_service_kit::app_notice::RELEASE_TOPIC, 3),
        ] {
            let payload =
                serde_json::to_string(&AppNotice::new("app-a", topic, version)).unwrap();
            let notice = parse_notice(&payload).unwrap();
            assert_eq!(forwarder.forward(&notice).await, 1);
            let calls = recorder.0.lock().unwrap().clone();
            let sent = sent_notice(&calls.last().unwrap().3);
            assert_eq!(
                (sent.topic.as_str(), sent.version, sent.spread_ms),
                (topic, version, 3_000)
            );
        }
    }

    /// `*` reaches every app's authenticated connections, each chunk under its own app.
    #[tokio::test]
    async fn a_app_wide_notice_reaches_every_app() {
        let manager = Arc::new(flare_im_transport::server::connection::ConnectionRegistry::new());
        connect(&manager, "a-1", "app-a", true).await;
        connect(&manager, "b-1", "app-b", true).await;
        connect(&manager, "b-anonymous", "app-b", false).await;
        let recorder = Arc::new(Recorder::default());
        let forwarder = forwarder(&manager, &recorder);
        let notice =
            parse_notice(r#"{"appId":"*","topic":"im.features","version":"3"}"#).unwrap();
        assert_eq!(forwarder.forward(&notice).await, 2);
        let mut calls = recorder.0.lock().unwrap().clone();
        calls.sort();
        let apps: Vec<(Option<String>, Vec<String>)> = calls
            .iter()
            .map(|(app, ids, _, _)| (app.clone(), ids.clone()))
            .collect();
        assert_eq!(
            apps,
            vec![
                (Some("app-a".into()), vec!["a-1".into()]),
                (Some("app-b".into()), vec!["b-1".into()]),
            ]
        );
        assert!(sent_notice(&calls[0].3).app_wide);
    }
}
