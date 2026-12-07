//! Test support for the wire-facing ports: a recording MQ push boundary and a context verified
//! the way the gRPC entry verifies `x-flare-ctx`.
use flare_im_core_contracts::Ctx;
use flare_im_core_message_pipeline::PushRepository;
use flare_im_core_protocol_grpc_types::common::{Event, Message, PushEnvelope};
use flare_im_server_runtime::SignedContextVerifier;
use flare_im_server_runtime::error::{FlareError, Result};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

/// `token` carried in request metadata and verified by `verifier`, as a signed RPC arrives.
pub(crate) fn verified_ctx(token: &str, verifier: &SignedContextVerifier) -> Ctx {
    let mut carrier = tonic::Request::new(());
    carrier
        .metadata_mut()
        .insert("x-flare-ctx", token.parse().unwrap());
    flare_im_server_runtime::grpc::middleware::signed_context::verify_signed_context_metadata(
        carrier.metadata(),
        verifier,
    )
    .unwrap()
}

/// Captures what reaches the MQ boundary; `fail_publish` simulates a fanout outage.
#[derive(Default)]
pub(crate) struct RecordingPushRepository {
    pub(crate) published: Mutex<Vec<(Event, Vec<String>)>>,
    pub(crate) fail_publish: AtomicBool,
}

impl PushRepository for RecordingPushRepository {
    async fn publish_message(
        &self,
        _ctx: &Ctx,
        _message: Message,
        _recipient_user_ids: Vec<String>,
        _conversation_id: String,
        _large_conversation: bool,
    ) -> Result<()> {
        unreachable!("event handling never publishes messages")
    }

    async fn publish_event(
        &self,
        _ctx: &Ctx,
        event: Event,
        recipient_user_ids: Vec<String>,
        _conversation_id: String,
    ) -> Result<()> {
        if self.fail_publish.load(Ordering::SeqCst) {
            return Err(FlareError::system("injected fanout outage"));
        }
        self.published
            .lock()
            .expect("published lock poisoned")
            .push((event, recipient_user_ids));
        Ok(())
    }

    async fn persistence_only_message(
        &self,
        _ctx: &Ctx,
        _message: Message,
        _conversation_id: String,
    ) -> Result<()> {
        unreachable!("event handling never persists messages")
    }

    async fn persistence_only_event(
        &self,
        _ctx: &Ctx,
        _event: Event,
        _conversation_id: String,
    ) -> Result<()> {
        unreachable!("durable events go through publish_event")
    }

    async fn push_only_message(
        &self,
        _ctx: &Ctx,
        _message: Message,
        _recipient_user_ids: Vec<String>,
        _conversation_id: String,
    ) -> Result<()> {
        unreachable!("event handling never pushes messages")
    }

    async fn push_only_event(
        &self,
        _ctx: &Ctx,
        _event: Event,
        _recipient_user_ids: Vec<String>,
        _conversation_id: String,
    ) -> Result<()> {
        unreachable!("durable events go through publish_event")
    }

    async fn publish_push_envelope(&self, _ctx: &Ctx, _envelope: PushEnvelope) -> Result<()> {
        unreachable!("event handling never publishes push envelopes")
    }
}
