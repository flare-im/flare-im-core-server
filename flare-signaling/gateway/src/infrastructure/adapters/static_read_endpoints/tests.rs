use super::*;
use crate::infrastructure::adapters::{
    ConversationReadGrpcPool, SignalingRouteGrpcPool, StorageSyncGrpcPool,
};
use flare_im_core_protocol_grpc::sync::sync_service_server::{SyncService, SyncServiceServer};
use flare_im_core_protocol_grpc_types::common::{Sync, SyncRes};
use futures::StreamExt;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Request, Response, Status};

/// A `registry` section; `None` ports are left out of the address book.
fn configured(mode: &str, ports: [Option<u16>; 4]) -> flare_im_server_runtime_config::Registry {
    let mut text = format!("mode = {mode:?}\n[static.core]\n");
    for (key, port) in [
        "conversation",
        "signaling_route",
        "storage_reader",
        "sync_orchestrator",
    ]
    .into_iter()
    .zip(ports)
    {
        if let Some(port) = port {
            text.push_str(&format!("{key} = \"http://127.0.0.1:{port}/\"\n"));
        }
    }
    toml::from_str::<toml::Value>(&text)
        .unwrap()
        .try_into()
        .unwrap()
}

#[test]
fn static_address_book_resolves_all_four_services() {
    let endpoints = StaticReadEndpoints::resolve(&configured(
        "static",
        [Some(41001), Some(41002), Some(41003), Some(41004)],
    ))
    .unwrap();
    assert_eq!(
        endpoints.conversation.as_deref(),
        Some("http://127.0.0.1:41001")
    );
    assert_eq!(endpoints.route.as_deref(), Some("http://127.0.0.1:41002"));
    assert_eq!(
        endpoints.storage_reader.as_deref(),
        Some("http://127.0.0.1:41003")
    );
    assert_eq!(endpoints.sync.as_deref(), Some("http://127.0.0.1:41004"));
}

#[test]
fn configured_registry_does_not_select_or_validate_static_targets() {
    let endpoints = StaticReadEndpoints::resolve(&configured("consul", [None; 4])).unwrap();
    assert!(endpoints.conversation.is_none());
    assert!(endpoints.route.is_none());
    assert!(endpoints.storage_reader.is_none());
    assert!(endpoints.sync.is_none());
}

#[test]
fn static_mode_rejects_a_missing_target() {
    for index in 0..4 {
        let mut ports = [Some(41001); 4];
        ports[index] = None;
        assert!(StaticReadEndpoints::resolve(&configured("static", ports)).is_err());
    }
}

#[derive(Clone, Default)]
struct LoopbackSync {
    calls: Arc<AtomicUsize>,
}

#[tonic::async_trait]
impl SyncService for LoopbackSync {
    async fn execute_sync(
        &self,
        _: Request<Sync>,
    ) -> std::result::Result<Response<SyncRes>, Status> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(Response::new(SyncRes::default()))
    }
}

struct Listener {
    port: u16,
    accepted: Arc<AtomicUsize>,
    calls: Arc<AtomicUsize>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for Listener {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn listener() -> Listener {
    let socket = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = socket.local_addr().unwrap().port();
    let accepted = Arc::new(AtomicUsize::new(0));
    let accepting = accepted.clone();
    let incoming = TcpListenerStream::new(socket).map(move |socket| {
        if socket.is_ok() {
            accepting.fetch_add(1, Ordering::SeqCst);
        }
        socket
    });
    let service = LoopbackSync::default();
    let calls = service.calls.clone();
    let task = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(SyncServiceServer::new(service))
            .serve_with_incoming(incoming)
            .await
            .unwrap();
    });
    Listener {
        port,
        accepted,
        calls,
        task,
    }
}

#[tokio::test]
async fn static_pools_reach_typed_listeners_despite_discovery_aliases() {
    let listeners = [
        listener().await,
        listener().await,
        listener().await,
        listener().await,
    ];
    let endpoints = StaticReadEndpoints::resolve(&configured(
        "static",
        std::array::from_fn(|i| Some(listeners[i].port)),
    ))
    .unwrap();
    let conversation = ConversationReadGrpcPool::new_with_service_name(
        "alias-conversation".into(),
        crate::infrastructure::adapters::connection_context::test_support::test_signer(),
        Default::default(),
    )
    .with_static_endpoint(endpoints.conversation);
    let route =
        SignalingRouteGrpcPool::new_with_service_name("alias-route".into(), Default::default())
            .with_static_endpoint(endpoints.route);
    let storage_sync = StorageSyncGrpcPool::new_with_service_names(
        "alias-storage".into(),
        "alias-sync".into(),
        Default::default(),
    )
    .with_static_endpoints(endpoints.storage_reader, endpoints.sync);
    tokio::time::timeout(Duration::from_secs(3), async {
        conversation
            .ensure_client()
            .await
            .expect("typed Conversation target");
        route.ensure_client().await.expect("typed Route target");
        storage_sync
            .ensure_storage_reader_client()
            .await
            .expect("typed Storage target");
        let mut sync = storage_sync
            .ensure_sync_client()
            .await
            .expect("typed Sync target");
        sync.execute_sync(Sync::default())
            .await
            .expect("real Sync RPC");
        storage_sync
            .ensure_sync_client()
            .await
            .expect("cached typed Sync client");
        for listener in &listeners {
            while listener.accepted.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
            assert_eq!(listener.accepted.load(Ordering::SeqCst), 1);
        }
    })
    .await
    .expect("all configured listeners must receive their connections");
    assert_eq!(listeners[3].calls.load(Ordering::SeqCst), 1);
}
