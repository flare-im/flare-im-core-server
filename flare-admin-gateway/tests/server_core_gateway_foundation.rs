use flare_im_server_runtime::{
    auth::{AuthProviderConfig, build_core_jwt_token_validator},
    context::Ctx,
    http::{ContextFromHeaders, HttpApiError},
};

#[test]
fn gateway_generic_foundation_comes_from_server_core() {
    assert!(
        std::any::type_name::<HttpApiError>()
            .starts_with("flare_im_server_runtime::transport::http::")
    );
    assert!(
        std::any::type_name::<AuthProviderConfig>()
            .starts_with("flare_im_server_runtime::infra::auth::")
    );

    fn assert_context_ext<T: ContextFromHeaders>() {}
    assert_context_ext::<Ctx>();

    let _builder = build_core_jwt_token_validator;
}
