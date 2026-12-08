use flare_admin_gateway::bootstrap::config::AdminGatewayConfig;
use flare_im_core_service_kit::config::{
    PRODUCT,
    examples::{environments, example_vars, repo_config_dir},
};
use flare_im_server_runtime::config::{ConfigArgs, ConfigTree};

#[test]
fn committed_config_loads_with_the_deployment_issuer_registry() {
    let directory = repo_config_dir(env!("CARGO_MANIFEST_DIR"));
    for environment in environments(&directory) {
        let mut values = example_vars(&directory, &[]);
        let args = ConfigArgs {
            config: vec![directory.clone()],
            env: Some(environment),
            ..Default::default()
        };
        let unconfigured = ConfigTree::from_sources(&PRODUCT, &args, values.clone()).unwrap();
        assert!(AdminGatewayConfig::load(&unconfigured).is_err());
        values.insert(
            "FLARE_CORE__SERVICES__ADMIN_GATEWAY__RPC_SIGNING_KEY".into(),
            "env:MANAGEMENT_RPC".into(),
        );
        values.insert("FLARE_CORE__SERVICES__ADMIN_GATEWAY__ISSUERS".into(),
            r#"[{kid="operator",public_key="env:MANAGEMENT_HTTP",permission_prefixes=["core:"],apps=["test"]}]"#.into());
        values.insert("MANAGEMENT_RPC".into(), "rpc-key-placeholder".into());
        values.insert("MANAGEMENT_HTTP".into(), "http-key-placeholder".into());
        let configured = ConfigTree::from_sources(&PRODUCT, &args, values).unwrap();
        AdminGatewayConfig::load(&configured).unwrap();
    }
}
