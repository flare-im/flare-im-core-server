//! Select the payment provider from the application's authorized client catalog.

use flare_im_core_capability_core::plugin::ui::{ClientPlugin, UiPaymentProvider};

/// The first configured operation among the catalog's authorized transient operations.
pub fn catalog_payment_provider(
    candidates: &[String],
    plugins: &[ClientPlugin],
) -> Option<UiPaymentProvider> {
    candidates.iter().find_map(|operation| {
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
                operation: operation.clone(),
            })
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
            catalog_payment_provider(&["example.pay.ticket".into()], &plugins),
            Some(UiPaymentProvider {
                plugin_id: "example.pay".into(),
                operation: "example.pay.ticket".into(),
            })
        );
        // Not configured, not transient, not authorized for this viewer, or another plugin's.
        assert_eq!(catalog_payment_provider(&[], &plugins), None);
        assert_eq!(
            catalog_payment_provider(&["example.pay.order".into()], &plugins),
            None
        );
        assert_eq!(
            catalog_payment_provider(&["example.pay.ticket".into()], &plugins[..1]),
            None,
            "a plugin cannot name itself the provider by listing the operation"
        );
        assert_eq!(
            catalog_payment_provider(&["example.payx.ticket".into()], &plugins),
            None
        );
    }

    #[test]
    fn candidates_follow_configuration_order_and_skip_unreachable_operations() {
        let first = "plugin.example.pay.ticket";
        let second = "plugin.example.ledger.ticket";
        let configured = [first.into(), second.into()];
        let plugins = [
            plugin("plugin.example.ledger", &[second], &[second]),
            plugin("plugin.example.pay", &[first], &[first]),
        ];
        assert_eq!(
            catalog_payment_provider(&configured, &plugins),
            Some(UiPaymentProvider {
                plugin_id: "plugin.example.pay".into(),
                operation: first.into(),
            })
        );
        assert_eq!(
            catalog_payment_provider(&configured, &plugins[..1]),
            Some(UiPaymentProvider {
                plugin_id: "plugin.example.ledger".into(),
                operation: second.into(),
            })
        );
        assert_eq!(catalog_payment_provider(&configured, &[]), None);
    }
}
