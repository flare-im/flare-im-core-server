//! Test support: a context verified the way the gRPC entry verifies `x-flare-ctx`.
use flare_im_core_contracts::Ctx;
use flare_im_server_runtime::SignedContextVerifier;

/// `token` carried in request metadata and verified by `verifier`, as a signed RPC arrives.
pub(crate) fn verified_ctx(token: &str, verifier: &SignedContextVerifier) -> Ctx {
    let mut request = tonic::Request::new(());
    flare_im_server_runtime::set_signed_context_token(&mut request, token).unwrap();
    flare_im_server_runtime::grpc::middleware::signed_context::verify_signed_context_metadata(
        request.metadata(),
        verifier,
    )
    .unwrap()
}
