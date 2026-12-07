//! A plugin endpoint for handler tests: records every call (operation, ticket, payload) and answers
//! with `respond(operation, payload)`. An error `grpc:<code>` or `grpc:<code>:<reason>` (code
//! `permission_denied`, `unauthenticated`, `failed_precondition`, `unavailable`) answers that gRPC
//! status instead of `ok: false`, with `reason` as its `ErrorDetail.reason`. Any other error
//! `<code>` or `<code>\n<message>` answers `ok: false` with that `error_code` and `error_message`.
use flare_im_core_capability_core::plugin::invocation::PLUGIN_CALL_HEADER;
use flare_im_core_protocol_grpc::capability::{
    GenericRequest, GenericResponse,
    extension_plugin_service_server::{ExtensionPluginService, ExtensionPluginServiceServer},
};
use serde_json::Value;
use std::sync::{Arc, Mutex};
use tonic::{Request, Response, Status};

pub(crate) type Respond = dyn Fn(&str, &Value) -> Result<Value, String> + Send + Sync;

#[derive(Clone)]
pub(crate) struct RecordedCall {
    pub operation: String,
    pub ticket: String,
    pub reauthentication_proof: Option<String>,
    /// Whether the call carried a Core signed context (`x-flare-ctx`) header.
    pub signed_context_header: bool,
    pub payload: Value,
    pub metadata: std::collections::HashMap<String, String>,
}

impl std::fmt::Debug for RecordedCall {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RecordedCall")
            .field("operation", &self.operation)
            .field("payload", &self.payload)
            .field("metadata", &self.metadata)
            .finish_non_exhaustive()
    }
}

struct Endpoint {
    calls: Arc<Mutex<Vec<RecordedCall>>>,
    respond: Arc<Respond>,
}

#[tonic::async_trait]
impl ExtensionPluginService for Endpoint {
    async fn call(
        &self,
        request: Request<GenericRequest>,
    ) -> Result<Response<GenericResponse>, Status> {
        let ticket = request
            .metadata()
            .get(PLUGIN_CALL_HEADER)
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .to_string();
        let reauthentication_proof = request
            .metadata()
            .get(flare_im_core_capability_core::plugin::staff_reauth::STAFF_REAUTH_HEADER)
            .and_then(|v| v.to_str().ok())
            .map(str::to_owned);
        let signed_context_header = request.metadata().get("x-flare-ctx").is_some();
        let body = request.into_inner();
        let payload: Value = body
            .payload
            .as_ref()
            .and_then(|any| serde_json::from_slice(&any.value).ok())
            .unwrap_or(Value::Null);
        self.calls.lock().unwrap().push(RecordedCall {
            operation: body.operation.clone(),
            ticket,
            reauthentication_proof,
            signed_context_header,
            payload: payload.clone(),
            metadata: body.metadata.clone(),
        });
        let answer = (self.respond)(&body.operation, &payload);
        let (ok, data, error_code, error_message) = match answer {
            Ok(data) => (true, data, String::new(), String::new()),
            Err(code) if code.starts_with("grpc:") => return Err(scripted_status(&code[5..])),
            Err(code) => {
                let (code, message) = code.split_once('\n').unwrap_or((code.as_str(), ""));
                (false, Value::Null, code.to_owned(), message.to_owned())
            }
        };
        Ok(Response::new(GenericResponse {
            ok,
            request_id: body.request_id,
            payload: Some(prost_types::Any {
                type_url: "type.googleapis.com/flare.capability.v1.PayloadJson".into(),
                value: serde_json::to_vec(&data).unwrap(),
            }),
            error_code,
            error_message,
        }))
    }
}

/// `<code>[:<reason>]` as a status (see the module docs).
fn scripted_status(spec: &str) -> Status {
    use flare_im_server_runtime::error::{ErrorBuilder, ErrorCode};
    let (code, reason) = spec.split_once(':').unwrap_or((spec, ""));
    let code = match code {
        "permission_denied" => tonic::Code::PermissionDenied,
        "unauthenticated" => tonic::Code::Unauthenticated,
        "failed_precondition" => tonic::Code::FailedPrecondition,
        _ => tonic::Code::Unavailable,
    };
    if reason.is_empty() {
        return Status::new(code, "scripted refusal");
    }
    flare_im_server_runtime::error::grpc::with_code(
        Status::from(ErrorBuilder::new(ErrorCode::PermissionDenied, reason).build_error()),
        code,
    )
}

pub(crate) struct PluginServer {
    pub authority: String,
    pub calls: Arc<Mutex<Vec<RecordedCall>>>,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
}

impl PluginServer {
    pub(crate) async fn start(respond: Arc<Respond>) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let (stop, rx) = tokio::sync::oneshot::channel();
        tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(ExtensionPluginServiceServer::new(Endpoint {
                    calls: calls.clone(),
                    respond,
                }))
                .serve_with_incoming_shutdown(
                    tokio_stream::wrappers::TcpListenerStream::new(listener),
                    async {
                        rx.await.ok();
                    },
                ),
        );
        Self {
            authority: format!("http://{addr}"),
            calls,
            stop: Some(stop),
        }
    }
    pub(crate) fn calls(&self) -> Vec<RecordedCall> {
        self.calls.lock().unwrap().clone()
    }
}

impl Drop for PluginServer {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
    }
}
