use super::*;
use flare_im_core_protocol_grpc::sync::{
    sync_service_client::SyncServiceClient,
    sync_service_server::{SyncService, SyncServiceServer},
};
use flare_im_core_protocol_grpc_types::common::{Sync, SyncRes};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tonic::{Request, Response, Status};

fn incoming(
    listener: tokio::net::TcpListener,
) -> impl futures::Stream<Item = std::io::Result<tokio::net::TcpStream>> + Send + Unpin {
    Box::pin(futures::stream::unfold(listener, |listener| async move {
        let stream = listener.accept().await.map(|(stream, _)| stream);
        Some((stream, listener))
    }))
}

/// 静态注册模式下的地址簿：只登记给出的段键。
fn static_registry(entries: &[(&str, String)]) -> Arc<Registry> {
    let mut vars = vec![(
        "FLARE_CORE__REGISTRY__MODE".to_string(),
        "static".to_string(),
    )];
    for (key, url) in entries {
        vars.push((
            format!(
                "FLARE_CORE__REGISTRY__STATIC__CORE__{}",
                key.to_ascii_uppercase()
            ),
            url.clone(),
        ));
    }
    let tree = flare_im_server_runtime_config::ConfigTree::from_sources(
        &flare_im_core_service_kit::config::PRODUCT,
        &flare_im_server_runtime_config::ConfigArgs::default(),
        vars,
    )
    .expect("config tree");
    Arc::new(tree.runtime().registry.clone())
}

fn adapters(registry: Arc<Registry>) -> GrpcSyncAdapters {
    GrpcSyncAdapters::new(None, ConsulAgent::new(), registry)
}

#[tokio::test]
async fn static_sync_refuses_a_dependency_missing_from_the_address_book() {
    let adapters = adapters(static_registry(&[(
        "conversation",
        "http://127.0.0.1:41101".into(),
    )]));
    assert!(adapters.create_channel(STORAGE_READER).await.is_err());
    assert!(adapters.create_channel(CONVERSATION).await.is_ok());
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

#[tokio::test]
async fn static_sync_channels_reach_the_address_book_listeners() {
    let conversation = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let storage = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let registry = static_registry(&[
        (
            "conversation",
            format!("http://{}", conversation.local_addr().unwrap()),
        ),
        (
            "storage_reader",
            format!("http://{}", storage.local_addr().unwrap()),
        ),
    ]);
    let service = LoopbackSync::default();
    let calls = service.0.clone();
    let conversation_service = service.clone();
    let conversation_server = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(SyncServiceServer::new(conversation_service))
            .serve_with_incoming(incoming(conversation))
            .await
            .unwrap();
    });
    let storage_server = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(SyncServiceServer::new(service))
            .serve_with_incoming(incoming(storage))
            .await
            .unwrap();
    });
    let result = tokio::time::timeout(Duration::from_secs(3), async {
        let adapters = adapters(registry);
        for dependency in [CONVERSATION, STORAGE_READER] {
            let channel = adapters
                .create_channel(dependency)
                .await
                .expect("configured dependency channel");
            SyncServiceClient::new(channel)
                .execute_sync(Sync::default())
                .await
                .expect("actual RPC at configured listener");
        }
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    })
    .await;
    conversation_server.abort();
    storage_server.abort();
    result.expect("both configured dependency listeners must answer");
}
