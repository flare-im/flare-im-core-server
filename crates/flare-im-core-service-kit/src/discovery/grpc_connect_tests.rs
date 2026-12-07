use super::*;
use crate::service_names::{
    CAPABILITY, CONVERSATION, MEDIA, MESSAGE_INGEST, ORCHESTRATOR, PUSH_PROXY, SIGNALING_ONLINE,
    SIGNALING_ROUTE, STORAGE_READER, SYNC_ORCHESTRATOR,
};
use flare_im_core_protocol_grpc::sync::{
    sync_service_client::SyncServiceClient,
    sync_service_server::{SyncService, SyncServiceServer},
};
use flare_im_core_protocol_grpc_types::common::{Sync, SyncRes};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tonic::{Request, Response, Status};

/// 静态注册：同 Cell 依赖都在地址簿 `registry.static.core` 里，地址是 `address:port`。
pub(crate) fn configured(address: &str, port: u16) -> flare_im_server_runtime_config::Registry {
    let mut book = String::from("[static.core]\n");
    for key in [
        "conversation",
        "storage_reader",
        "signaling_online",
        "signaling_route",
        "sync_orchestrator",
        "message_ingest",
        "orchestrator",
        "media",
        "capability",
        "push_proxy",
    ] {
        book.push_str(&format!("{key} = \"http://{address}:{port}\"\n"));
    }
    let value: toml::Value = toml::from_str(&book).unwrap();
    value.try_into().expect("static registry")
}

/// 静态注册但地址簿为空。
pub(crate) fn empty_static() -> flare_im_server_runtime_config::Registry {
    toml::Value::Table(Default::default())
        .try_into()
        .expect("static registry")
}

#[test]
fn shared_static_maps_canonical_dependencies_and_refuses_unknown_names() {
    let registry = configured("127.0.0.1", 41231);
    for dependency in [
        CONVERSATION,
        STORAGE_READER,
        SIGNALING_ONLINE,
        SIGNALING_ROUTE,
        SYNC_ORCHESTRATOR,
        MESSAGE_INGEST,
        ORCHESTRATOR,
        MEDIA,
        CAPABILITY,
        PUSH_PROXY,
    ] {
        assert_eq!(
            registry.static_endpoint(dependency).unwrap(),
            "http://127.0.0.1:41231"
        );
    }
    assert!(registry.static_endpoint("alias-conversation").is_err());
    assert!(empty_static().static_endpoint(CONVERSATION).is_err());
}

#[derive(Clone, Default)]
struct LoopbackSync(Arc<AtomicUsize>);

#[tonic::async_trait]
impl SyncService for LoopbackSync {
    async fn execute_sync(
        &self,
        _: Request<Sync>,
    ) -> std::result::Result<Response<SyncRes>, Status> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(Response::new(SyncRes::default()))
    }
}

pub(crate) struct ProbeServer {
    pub(crate) port: u16,
    pub(crate) calls: Arc<AtomicUsize>,
    task: tokio::task::JoinHandle<()>,
}

impl Drop for ProbeServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub(crate) async fn probe_server() -> ProbeServer {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let service = LoopbackSync::default();
    let calls = service.0.clone();
    let incoming = Box::pin(futures::stream::unfold(listener, |listener| async move {
        let stream = listener.accept().await.map(|(stream, _)| stream);
        Some((stream, listener))
    }));
    let task = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(SyncServiceServer::new(service))
            .serve_with_incoming(incoming)
            .await
            .unwrap();
    });
    ProbeServer { port, calls, task }
}

pub(crate) async fn probe(channel: Channel) {
    let result = tokio::time::timeout(
        Duration::from_secs(3),
        SyncServiceClient::new(channel).execute_sync(Sync::default()),
    )
    .await;
    assert!(result.is_ok());
    assert!(result.unwrap().is_ok());
}

#[tokio::test]
async fn shared_static_lazy_aliases_reach_conversation_and_storage_typed_listeners() {
    for (dependency, alias) in [
        (CONVERSATION, "alias-conversation"),
        (STORAGE_READER, "alias-storage"),
    ] {
        let server = probe_server().await;
        let registry = configured("127.0.0.1", server.port);
        let channel =
            connect_grpc_channel_lazy(&registry, dependency, alias, "http://127.0.0.1:1").unwrap();
        probe(channel).await;
        assert_eq!(server.calls.load(Ordering::SeqCst), 1);
    }
}

#[tokio::test]
async fn shared_static_async_alias_uses_typed_dependency_before_discovery() {
    let server = probe_server().await;
    let registry = configured("127.0.0.1", server.port);
    let channel = connect_grpc_channel_with_policy(
        &crate::discovery::ConsulAgent::new(),
        &registry,
        CONVERSATION,
        "alias-conversation",
        "http://127.0.0.1:1",
        StaticChannelPolicy::DEFAULT,
    )
    .await
    .unwrap();
    probe(channel).await;
    assert_eq!(server.calls.load(Ordering::SeqCst), 1);
}
