use flare_im_core_service_kit::gateway::GatewayScope;
use flare_im_server_runtime::{
    context::Ctx,
    http::{ContextFromHeaders, HttpApiError},
};

#[test]
fn gateway_shared_contracts_live_in_im_core_and_server_core() {
    let scope_type = std::any::type_name::<GatewayScope>();
    let error_type = std::any::type_name::<HttpApiError>();
    let ctx_type = std::any::type_name::<Ctx>();

    assert!(scope_type.starts_with("flare_im_core_service_kit::gateway::"));
    assert!(error_type.starts_with("flare_im_server_runtime::transport::http::"));
    assert!(
        ctx_type
            .starts_with("alloc::sync::Arc<flare_im_server_runtime::base::context::core::Context>")
    );
}

#[test]
fn gateway_context_extension_is_owned_by_server_core_http() {
    fn assert_ext<T: ContextFromHeaders>() {}

    assert_ext::<Ctx>();
}
