//! `plugin.paymentProvider`: the transient operation of the plugin that holds this deployment's
//! payment credentials (`FLARE_CORE_PLUGIN_PAYMENT_PROVIDER`, for example
//! `plugin.example.payments.ticket`).
//!
//! A host's payment confirmation hands the credential it collects to this operation only, never to
//! the plugin that asked for the payment; the plugin gets a one-time ticket instead. Unset (the
//! default) means no deployment-named provider: no client can confirm a payment. The name is the
//! platform's, never a manifest's, so publishing a plugin cannot make it the provider.

pub const PLUGIN_PAYMENT_PROVIDER_ENV: &str = "FLARE_CORE_PLUGIN_PAYMENT_PROVIDER";

/// The configured provider operation, when it reads as an operation id.
pub fn plugin_payment_provider() -> Option<String> {
    let value = std::env::var(PLUGIN_PAYMENT_PROVIDER_ENV).ok()?;
    let value = value.trim();
    if value.is_empty() {
        return None;
    }
    if !valid_operation(value) {
        tracing::warn!(
            "{PLUGIN_PAYMENT_PROVIDER_ENV} is not an operation id: no payment provider is named"
        );
        return None;
    }
    Some(value.to_owned())
}

fn valid_operation(value: &str) -> bool {
    value.len() <= 128
        && value.contains('.')
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_.-".contains(&b))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_an_operation_id_names_a_provider() {
        assert!(valid_operation("plugin.example.payments.ticket"));
        assert!(!valid_operation("example"));
        assert!(!valid_operation("plugin.example payments"));
        assert!(!valid_operation(&format!("a.{}", "b".repeat(130))));
    }
}
