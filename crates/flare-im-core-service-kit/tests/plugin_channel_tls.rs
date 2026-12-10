use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use flare_im_core_protocol_grpc::capability::{
    GenericRequest, GenericResponse,
    extension_plugin_service_client::ExtensionPluginServiceClient,
    extension_plugin_service_server::{ExtensionPluginService, ExtensionPluginServiceServer},
};
use flare_im_core_service_kit::discovery::PluginChannels;
use rcgen::{BasicConstraints, CertificateParams, IsCa, Issuer, KeyPair};
use tokio::net::TcpListener;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::{Identity, Server, ServerTlsConfig};
use tonic::{Request, Response, Status};

struct Probe(Arc<AtomicUsize>);

#[tonic::async_trait]
impl ExtensionPluginService for Probe {
    async fn call(&self, _: Request<GenericRequest>) -> Result<Response<GenericResponse>, Status> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Ok(Response::new(GenericResponse {
            ok: true,
            ..Default::default()
        }))
    }
}

async fn call(
    channels: &PluginChannels,
    authority: &str,
) -> Result<Response<GenericResponse>, Status> {
    let channel = channels.resolve(authority).unwrap();
    tokio::time::timeout(
        Duration::from_secs(3),
        ExtensionPluginServiceClient::new(channel).call(GenericRequest::default()),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn tls_validates_the_plugin_origin_and_ca() {
    let mut ca_params = CertificateParams::default();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca_key = KeyPair::generate().unwrap();
    let ca = ca_params.self_signed(&ca_key).unwrap();
    let wrong_ca = ca_params
        .self_signed(&KeyPair::generate().unwrap())
        .unwrap();
    let issuer = Issuer::new(ca_params, ca_key);
    let channels = PluginChannels::new(Some(ca.pem().into_bytes()), false);
    for (hostname, succeeds) in [("127.0.0.1", true), ("wrong.example", false)] {
        let key = KeyPair::generate().unwrap();
        let cert = CertificateParams::new(vec![hostname.into()])
            .unwrap()
            .signed_by(&key, &issuer)
            .unwrap();
        let mut server = Server::builder()
            .tls_config(
                ServerTlsConfig::new()
                    .identity(Identity::from_pem(cert.pem(), key.serialize_pem())),
            )
            .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let authority = format!("https://{}", listener.local_addr().unwrap());
        let calls = Arc::new(AtomicUsize::new(0));
        let task = tokio::spawn(
            server
                .add_service(ExtensionPluginServiceServer::new(Probe(calls.clone())))
                .serve_with_incoming(TcpListenerStream::new(listener)),
        );
        assert_eq!(
            call(&channels, &authority).await.is_ok(),
            succeeds,
            "{hostname}"
        );
        if succeeds {
            let untrusted = PluginChannels::new(Some(wrong_ca.pem().into_bytes()), false);
            assert!(call(&untrusted, &authority).await.is_err());
        }
        assert_eq!(calls.load(Ordering::Relaxed), usize::from(succeeds));
        task.abort();
    }
    assert!(channels.resolve("127.0.0.1:7900").is_err());
    assert!(channels.resolve("http://127.0.0.1:7900").is_err());
    let local = PluginChannels::new(None, true);
    assert!(local.resolve("http://127.0.0.1:7900").is_ok());
    assert!(local.resolve("http://127.0.0.1:7900/path").is_err());
    assert!(local.resolve("http://example.com:7900").is_err());
    assert!(local.resolve("https://example.com:7900").is_err());
}
