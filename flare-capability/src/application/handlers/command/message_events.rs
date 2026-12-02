//! Business-neutral observations of the durable, accepted main message stream.
//! Delivery is at least once; plugins deduplicate the stable event id. A partial
//! fanout retries the record, so successful subscribers can see it again.
use crate::domain::ports::capability::{
    CapabilityPolicyBackend, PluginEventDelivery, PluginEventDeliveryError, PluginEventDeliveryPort,
};
use crate::domain::read_repo::PluginAuthorizationReader;
use flare_im_core_capability_core::plugin::{
    event::*, invocation::PluginCallSigner, runtime::digest_bytes,
};
use flare_im_server_runtime::mq::consumer::ConsumerError;
use futures_util::StreamExt;
use std::{sync::Arc, time::Duration};

pub struct MessageEventHandler {
    authorization: Arc<dyn PluginAuthorizationReader>,
    policy: Arc<dyn CapabilityPolicyBackend>,
    signer: Arc<PluginCallSigner>,
    transport: Arc<dyn PluginEventDeliveryPort>,
}
impl MessageEventHandler {
    pub fn new(
        authorization: Arc<dyn PluginAuthorizationReader>,
        policy: Arc<dyn CapabilityPolicyBackend>,
        signer: Arc<PluginCallSigner>,
        transport: Arc<dyn PluginEventDeliveryPort>,
    ) -> Self {
        Self {
            authorization,
            policy,
            signer,
            transport,
        }
    }
    /// Fans one accepted message event out to every authorized subscriber.
    pub async fn deliver(&self, event: PluginMessageEvent) -> Result<(), ConsumerError> {
        let now = chrono::Utc::now().timestamp_millis();
        let directory = self
            .authorization
            .event_directory(&event.app)
            .await
            .map_err(|_| ConsumerError::Handler("plugin event directory unavailable".into()))?;
        let mut result = if directory.unavailable_grants.is_empty() {
            Ok(())
        } else {
            Err(ConsumerError::Handler(
                "plugin event subscription release temporarily unavailable".into(),
            ))
        };
        if directory.subscriptions.is_empty() {
            return result;
        }
        let snapshot = directory.routes.ok_or_else(|| {
            ConsumerError::Handler("plugin event routing projection unavailable".into())
        })?;
        snapshot
            .validate(now)
            .map_err(|_| ConsumerError::Handler("plugin event projection stale".into()))?;
        if snapshot.tenant_id != event.app {
            return Err(ConsumerError::DeadLetter(
                "plugin event tenant mismatch".into(),
            ));
        }
        let mut pending = futures_util::stream::FuturesUnordered::new();
        for (grant, operation) in &directory.subscriptions {
            if let Some((plugin, subscription)) = snapshot
                .plugins
                .iter()
                .find(|p| &p.grant.grant_id == grant)
                .and_then(|plugin| {
                    plugin
                        .manifest()
                        .event_subscriptions
                        .iter()
                        .find(|s| &s.operation == operation && s.event_type == event.event_type)
                        .map(|subscription| (plugin, subscription))
                })
            {
                pending.push(self.deliver_to(
                    &event,
                    plugin,
                    subscription,
                    snapshot.valid_until_ms,
                ));
                if pending.len() >= 8
                    && let Some(current) = pending.next().await
                {
                    result = result.and(current);
                }
            } else {
                result = Err(ConsumerError::Handler(
                    "plugin event subscription temporarily unroutable".into(),
                ));
            }
        }
        // Every subscriber is attempted even when another subscriber is down.
        while let Some(current) = pending.next().await {
            result = result.and(current);
        }
        result
    }
    async fn deliver_to(
        &self,
        event: &PluginMessageEvent,
        plugin: &flare_im_core_capability_core::plugin::runtime::ResolvedPlugin,
        subscription: &PluginEventSubscription,
        lease: i64,
    ) -> Result<(), ConsumerError> {
        let now = chrono::Utc::now().timestamp_millis();
        if now >= lease {
            return Err(ConsumerError::Handler(
                "plugin event projection expired during fanout".into(),
            ));
        }
        if plugin
            .authorize_event(
                &event.event_type,
                &subscription.operation,
                &event.data.actor_id,
                now,
            )
            .is_err()
        {
            return Err(ConsumerError::Handler(
                "plugin event desired subscription is not currently authorized".into(),
            ));
        }
        match self
            .policy
            .ensure_not_suspended(&event.app, &subscription.operation)
            .await
        {
            Ok(()) => {}
            Err(crate::domain::aggregate::capability::CapabilityError::PolicyDenied(_)) => {
                return Ok(());
            }
            Err(_) => {
                return Err(ConsumerError::Handler(
                    "plugin event policy storage unavailable".into(),
                ));
            }
        }
        let mut delivered = event.clone();
        let active_since_ms = self
            .authorization
            .event_active_since_ms(
                &event.app,
                &plugin.grant.grant_id,
                plugin.grant.revision,
                &plugin.configuration_digest,
            )
            .await
            .map_err(|_| ConsumerError::Handler("plugin event activation unavailable".into()))?
            .ok_or_else(|| ConsumerError::Handler("plugin event activation not proven".into()))?;
        if event.time < active_since_ms {
            return Ok(());
        }
        if !subscription.include_body {
            delivered.data.text = None;
        }
        let bytes = serde_json::to_vec(&delivered)
            .map_err(|_| ConsumerError::DeadLetter("plugin event encoding".into()))?;
        let op = plugin
            .manifest()
            .operation(&subscription.operation)
            .ok_or_else(|| ConsumerError::DeadLetter("plugin event operation missing".into()))?;
        let timeout = Duration::from_millis(u64::from(op.timeout_ms).min(3000));
        let claims = event_claims(
            event,
            plugin,
            subscription,
            &bytes,
            active_since_ms,
            now,
            lease,
        );
        let token = self
            .signer
            .sign_event(&claims, now)
            .map_err(|_| ConsumerError::Handler("plugin event lease expired".into()))?;
        self.transport
            .deliver(
                PluginEventDelivery {
                    grpc_authority: &plugin.deployment.grpc_authority,
                    operation: &subscription.operation,
                    event_id: &event.id,
                    body: bytes,
                    ticket: &token,
                },
                timeout,
            )
            .await
            .map_err(delivery_error)
    }
}

fn event_claims(
    event: &PluginMessageEvent,
    plugin: &flare_im_core_capability_core::plugin::runtime::ResolvedPlugin,
    subscription: &PluginEventSubscription,
    bytes: &[u8],
    active_since_ms: i64,
    now: i64,
    lease: i64,
) -> PluginEventClaims {
    PluginEventClaims {
        tenant_id: event.app.clone(),
        plugin_id: plugin.grant.plugin_id.clone(),
        plugin_version: plugin.grant.plugin_version.clone(),
        manifest_digest: plugin.grant.manifest_digest.clone(),
        deployment_id: plugin.deployment.deployment_id.clone(),
        grant_id: plugin.grant.grant_id.clone(),
        grant_revision: plugin.grant.revision,
        configuration_digest: plugin.configuration_digest.clone(),
        enabled_features: plugin
            .features
            .iter()
            .filter(|(_, enabled)| **enabled)
            .map(|(id, _)| id.clone())
            .collect(),
        active_since_ms,
        operation: subscription.operation.clone(),
        event_id: event.id.clone(),
        request_digest: digest_bytes(bytes),
        actor_id: event.data.actor_id.clone(),
        conversation_id: event.data.conversation_id.clone(),
        issued_at_ms: now,
        expires_at_ms: now
            .saturating_add(30_000)
            .min(plugin.grant.valid_until_ms)
            .min(lease),
    }
}

fn delivery_error(error: PluginEventDeliveryError) -> ConsumerError {
    match error {
        PluginEventDeliveryError::InvalidTicket => {
            ConsumerError::DeadLetter("plugin event ticket".into())
        }
        PluginEventDeliveryError::Unavailable => {
            ConsumerError::Handler("plugin event endpoint unavailable".into())
        }
        PluginEventDeliveryError::CallFailed => {
            ConsumerError::Handler("plugin event call failed".into())
        }
        PluginEventDeliveryError::NotAcknowledged => {
            ConsumerError::Handler("plugin event not acknowledged".into())
        }
        PluginEventDeliveryError::Deadline => {
            ConsumerError::Handler("plugin event deadline".into())
        }
    }
}
