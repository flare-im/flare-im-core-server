//! The payment provider a viewer's catalog names (`plugin.paymentProvider`, configured in
//! `infrastructure::config::plugin_payment_provider`).

use flare_im_core_capability_core::plugin::ui::{ClientPlugin, UiPaymentProvider};

/// The provider a viewer's catalog names: the plugin of that catalog whose authorized transient
/// operations include `operation`. `None` when the viewer cannot reach it (not installed, disabled,
/// the operation not approved or stopped).
pub fn catalog_payment_provider(
    operation: Option<&str>,
    plugins: &[ClientPlugin],
) -> Option<UiPaymentProvider> {
    let operation = operation?;
    plugins
        .iter()
        .find(|plugin| {
            operation
                .strip_prefix(plugin.plugin_id.as_str())
                .is_some_and(|rest| rest.starts_with('.'))
                && plugin.transient_operations.contains(operation)
        })
        .map(|plugin| UiPaymentProvider {
            plugin_id: plugin.plugin_id.clone(),
            operation: operation.to_owned(),
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn plugin(plugin_id: &str, operations: &[&str], transient: &[&str]) -> ClientPlugin {
        serde_json::from_value(json!({
            "pluginId": plugin_id, "version": "1.0.0",
            "manifestDigest": format!("sha256:{}", "a".repeat(64)), "grantRevision": 1,
            "extensions": {"platforms": ["web"], "contributions": []},
            "operations": operations, "transientOperations": transient,
        }))
        .unwrap()
    }

    #[test]
    fn the_provider_is_the_configured_transient_operation_of_a_reachable_plugin() {
        let plugins = vec![
            plugin(
                "example.shop",
                &["example.shop.pay", "example.pay.ticket"],
                &["example.shop.pay"],
            ),
            plugin(
                "example.pay",
                &["example.pay.ticket", "example.pay.order"],
                &["example.pay.ticket"],
            ),
        ];
        assert_eq!(
            catalog_payment_provider(Some("example.pay.ticket"), &plugins),
            Some(UiPaymentProvider {
                plugin_id: "example.pay".into(),
                operation: "example.pay.ticket".into(),
            })
        );
        // Not configured, not transient, not authorized for this viewer, or another plugin's.
        assert_eq!(catalog_payment_provider(None, &plugins), None);
        assert_eq!(
            catalog_payment_provider(Some("example.pay.order"), &plugins),
            None
        );
        assert_eq!(
            catalog_payment_provider(Some("example.pay.ticket"), &plugins[..1]),
            None,
            "a plugin cannot name itself the provider by listing the operation"
        );
        assert_eq!(
            catalog_payment_provider(Some("example.payx.ticket"), &plugins),
            None
        );
    }
}
