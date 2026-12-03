use flare_im_core_service_kit::config::examples::{check_examples, repo_config_dir};

#[test]
fn committed_config_loads_in_every_environment() {
    let dir = repo_config_dir(env!("CARGO_MANIFEST_DIR"));
    let failures = check_examples(
        &dir,
        &[
            "FLARE_CORE_API_GATEWAY_TOKEN_SECRET",
            "FLARE_CORE_INTERNAL_CTX_PRIVATE_KEY",
        ],
        |t| flare_api_gateway::bootstrap::config::ApiGatewayConfig::load(t).map(|_| ()),
    );
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
