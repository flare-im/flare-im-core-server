# Integration guide

**English** · [中文](./INTEGRATION.zh-CN.md)

Wire Flare IM into your own product. After reading this you should be able to answer:
**how do I connect my identity system, how do I send a message, and what do I have to
build myself.**

> Get it running first: [QUICKSTART.md](./QUICKSTART.md) (five minutes, ends with a
> one-command self-check).

---

## 0. The boundary, up front

The open-source part is **communication infrastructure**: connections, messages,
conversations, sync, read receipts, recall, group conversations, media, offline push,
end-to-end encryption.

It does **not** include an account system — no signup/login, no friend relations, no group
member governance, no moments. That is not a crippled build; it is a division of labour.
Every product's identity system looks different, and bundling one would be a burden.

So the first step of any integration is always: **tell Flare who this connection is.**

---

## 1. Connect your identity system (the only mandatory step)

The gateway holds an `Arc<dyn TokenValidator>` — validation has been pluggable from the
start. Two routes:

### Route A: your service signs a JWT, Flare validates it (recommended — config, not code)

Best when you already have a login flow and can mint one extra token on success.

```
your login API ──signs JWT──> app ──connects with token──> Flare gateway (validates with the same secret)
```

Configure `config/services/flare-signaling-gateway.toml`:

```toml
[services.access_gateway]
token_issuer = "your-auth-service"   # must match the `iss` you sign with
token_ttl_seconds = 3600

[services.access_gateway.auth_provider]
mode = "core_jwt"                    # the default: validate JWT in-process
```

Secrets never go in the config file; inject them through the environment:

```bash
export FLARE_CORE_ACCESS_GATEWAY_TOKEN_SECRET="<at least 32 bytes>"
export FLARE_CORE_API_GATEWAY_TOKEN_SECRET="$FLARE_CORE_ACCESS_GATEWAY_TOKEN_SECRET"
```

If you also need to trust a second issuer (running old and new side by side during a
migration), add `trusted_token_issuers`:

```toml
[[services.access_gateway.trusted_token_issuers]]
issuer = "legacy-auth"
# secret also injected via the environment
```

The JWT you issue needs these claims:

| Claim | Meaning | Required |
|---|---|---|
| `sub` | User ID (Flare uses it as the message sender) | yes |
| `iss` | Issuer; must match the gateway config | yes |
| `exp` | Expiry | yes |
| `tenant_id` | Tenant; use `"0"` if single-tenant | yes |
| `device_id` | Device identifier, for multi-device | no |

**That's all.** You do not need to sync user profiles into Flare — display names and
avatars come from your business layer, see section 4.

### Route B: Flare calls your endpoint to validate

Best when the token isn't a JWT, or validation is non-trivial (checking a ban list, say).

```toml
[services.access_gateway.auth_provider]
mode = "http_hook"
hook_url = "https://your-service/internal/verify-token"
hook_timeout_ms = 800                           # default
hook_secret_header = "x-flare-auth-hook-secret" # default
# hook_secret injected via the environment; Flare sends it in the header above
```

Flare POSTs:

```json
{ "token": "...", "trace_id": "...", "request_id": "...", "path": "...", "method": "..." }
```

You return (note the field is `active`, not `valid`):

```json
{
  "active": true,
  "user_id": "u_123",
  "tenant_id": "0",
  "device_id": "optional",
  "expires_at": 1785999999,
  "scopes": [],
  "metadata": {}
}
```

`active: false`, a missing `user_id`, or a non-2xx response all reject the connection.
This route costs one network hop per connection (800 ms timeout by default) in exchange
for keeping validation entirely on your side.

### Route C: your identity service signs with per-application Ed25519 keys, Flare verifies locally

Best for a business system with its own identity service and one key set per application
(tenant). This is the default for business deployments: no call leaves Core when a user
connects. Hand Core each application's public keys, inline or as a file it re-reads every few
seconds (rotation needs no restart), on the signaling gateway and the API gateway:

```bash
export FLARE_CORE_APPLICATION_TOKEN_KEYS_FILE=/run/flare/application-token-keys.json
# or FLARE_CORE_APPLICATION_TOKEN_KEYS='<the same JSON inline>'
```

```json
{
  "issuer": "<the iss you sign with>",
  "audience": "<the aud of connect tokens>",
  "token_use": "<optional: required value of the token_use claim>",
  "applications": {
    "<tenant_id>": { "keys": [ { "kty": "OKP", "crv": "Ed25519", "kid": "<kid>", "x": "<base64url public key>" } ] }
  }
}
```

A token is accepted when its header is `alg: EdDSA` with a `kid` (no `jku`, `jwk`, `x5u`,
`crit`), its `tenant_id` claim names an application whose key set holds that `kid`, the
signature verifies, and `iss`, `aud`, `token_use` (when configured), `sub` and `exp` hold.
Claims Core reads: `sub` (user), `tenant_id`, `exp`, optional `iat`, `device_id`, `app_id` and
`sid`. A `sid` (UUID) binds the connection to an identity session that
`AuthRevocationService.RevokeIdentitySessions` revokes: Core kicks its connections and refuses
that session at admission afterwards, so revocation needs no callback either. Tokens these keys
do not know fall through to Route A and, when `hook_url` is set, to Route B; keep `mode =
"core_jwt"` without a `hook_url` to verify locally only.

---

## 2. Client integration

### Rust

```rust
use flare_im_core_engine::prelude::*;

let client = IMClient::new();
client.init(Some("my-app".into()), None).await?;

// the token comes from your login API, not from the SDK
let apis = client.login(&user_id, Some(&token), LoginDbKind::Sqlite, |_, _| {}).await?;

// send a text message
let conv = apis.conversation_api.get_or_create(&peer_id, &ConversationType::Single).await?;
let msg = apis.message_build_api.create_text(&conv.conversation_id, "hello", false, &[]).await?;
apis.message_api.send_no_oss(msg).await?;
```

### TypeScript / Web

```bash
npm install @flare-im/sdk
```

```ts
import { WebFlareImClient } from "@flare-im/sdk/web";

// the bridge loads the WASM runtime and local storage
const client = new WebFlareImClient(wrapWebHostBridge(bridge));
await client.login({ userId, token });   // token again comes from your login API
```

If that assembly looks tedious, `@flare-im/vue-ui` ships `createProductionAppClient()`
with the bridge, WASM and storage already wired — copy it first, then swap in your own
runtime.

Other platform packages live in
[`flare-im-core-sdk`](../../flare-im-core-sdk): Swift (iOS), Kotlin (Android),
Dart (Flutter), ArkTS/Cangjie (HarmonyOS). Same contract, naming idiomatic per language.

### Ready-made UI

```bash
npm install @flare-im/vue-ui     # 111 components, Vue 3
```

The four native platforms (Flutter / SwiftUI / Compose) implement the same component
contract; see [`flare-im-design`](../../flare-im-design). Not using it is fine — the SDK does
not depend on it.

---

## 3. Deployment

### Minimum viable

```bash
docker compose -f deploy/docker-compose.yml -f deploy/docker-compose.nats.yml up -d
./scripts/start_server.sh
```

### Three things to change for production

1. **Secrets.** `FLARE_CORE_ACCESS_GATEWAY_TOKEN_SECRET` and friends must come from a secret manager,
   at least 32 bytes. A weak secret means anyone can forge any user's identity.
2. **Storage.** Point the Postgres and object-storage entries in `config/services/*.toml`
   at your own instances.
3. **Push credentials.** For offline push, configure APNs (.p8) and FCM (service account
   JSON); see the channel implementations under `flare-push/`. Set
   `FLARE_CORE_PUSH_WORKER_OFFLINE_DELIVERY_BACKEND` explicitly (with `FLARE_CORE_ENV=production` the worker
   refuses to start without it), list every iOS bundle id in the APNs `topics`, apply for the
   instant messaging category with each Android maker before relying on Getui's vendor
   channels, point Push Proxy, Push Server and Push Worker at the same device binding Redis,
   and give Online `FLARE_CORE_SIGNALING_ONLINE_PUSH_PROXY_URL` with the Cell private key. Details:
   [offline-push-delivery.md](offline-push-delivery.md#deployment-settings).

Services are stateless — scale horizontally by adding replicas; session routing goes
through Consul discovery.

### Tenants

Every identity, conversation and message carries a `tenant_id` (default `"0"`; `""` and
`"default"` normalize to it). The core is **not** the source of truth for tenants — a
control plane (or your own admin system) is. The core only holds a **projection** and
enforces three things from it.

**Projection protocol.** The capability service implements
`flare.control.v1.TenantProjectionService` (`flare-im-protocol-grpc/proto/control_plane.proto`):

| RPC | Core behaviour |
|---|---|
| `UpsertTenant(TenantProjectionUpsert)` | Writes the `tenants` row **only if `version` is greater than the stored one**; returns `ProjectionAck{accepted, current_version}`. Same or older versions are ignored, not errors. `im_tenant_id` must match `^[0-9A-Za-z_-]{1,32}$`; `version` must be `>= 1`. |
| `GetVersions(GetVersionsRequest)` | Reconciliation: the `tenant_version` the core holds per tenant (`features_version` is always `0`). |
| `UpsertFeatureFlags` | `UNIMPLEMENTED` — the core has capability switches (`CapabilityService.SetTenantCapabilitySwitch`), not product feature flags. |

The initial model (`initial/seeds.sql`) seeds no tenant: every tenant, including a
single-tenant deployment's, becomes usable only after its projection is pushed.

**Admission policy.** The signaling gateway checks the projection *after* the token is
valid:

- `suspended` / `deleting` → the connection is rejected with `TENANT_UNAVAILABLE`, whatever
  the policy: before closing, the gateway sends an `ERROR` system frame (pre-negotiation
  JSON, like `CONNECT_ACK`) whose message is `TENANT_UNAVAILABLE`.
- Right after a suspension the gateway's cached status can still be `active` while the
  Online service already refuses to register the session. The client then gets
  `CONNECT_ACK` followed by a `KICKED` system frame (negotiated encoding) whose message and
  metadata `reason` are `TENANT_UNAVAILABLE`, and the connection is closed. Treat it like
  the pre-ACK rejection: do not reconnect in a loop.
- No projection for the tenant (or the projection database is unreachable) →
  `FLARE_CORE_ACCESS_GATEWAY_TENANT_POLICY` (or `services.access_gateway.tenant_policy`) decides:
  `lenient` (default) admits, `strict` rejects. Use `strict` in production and `lenient`
  for single-tenant / development setups. `strict` refuses to start without a projection
  database.
- Under `strict`, an unreachable projection database is not a verdict on the tenant: the
  rejection is transient. The `ERROR` frame before the close carries `SERVICE_UNAVAILABLE`
  as both the message and the metadata `code`, never `TENANT_UNAVAILABLE`. Reconnect with
  backoff. Message sends rejected by message-ingest for the same reason fail with
  `SERVICE_UNAVAILABLE` (HTTP 503 from the API gateway) and can be retried.
- If the Online service cannot read the projection while registering the session (for
  example during a brief database outage), it refuses the session under either policy, but
  as a transient failure: the `KICKED` frame after `CONNECT_ACK` carries
  `SERVICE_UNAVAILABLE`, never `TENANT_UNAVAILABLE`. Reconnect with backoff as after any
  other disconnect.
- The projection database is `services.access_gateway.postgres` (profile
  `[postgres.tenant_runtime]` in `config/base.toml`) or
  `FLARE_CORE_ACCESS_GATEWAY_TENANT_RUNTIME_POSTGRES_URL`. Without it the gateway does not enforce
  tenant status at all.

Gateways, ingest and sync read the projection through a process-local cache: at most one
database read per tenant per second, bounded to 1024 tenants; unknown tenants and failed
reads are cached for the same interval.

**Quota keys.** `TenantQuota.core` is the only part of the quota the core enforces; `0`
means "not limited by the tenant, fall back to the global config":

| Key | Enforced by | Falls back to |
|---|---|---|
| `core.send_qps` | message-ingest `SendRateLimiter` (tenant scope) | `services.message_ingest.send_rate_limit_tenant_per_second` |
| `core.sync_pull_qps` | signaling-gateway `SyncPullLimiter` (tenant scope) | `services.access_gateway.sync_pull_tenant_requests_per_second` |
| `core.max_online_devices_per_user` | stored in the projection; not enforced by the core yet | — |

`max_users`, `max_groups` and `max_group_members` are stored verbatim for the business
layer and are not enforced by the core.

**Suspending a tenant.** Push the projection with `status = SUSPENDED` (new connections
are refused from the next cache refresh), then call `OnlineService.KickTenant{tenant_id,
reason}`: the online service pages through `tenant:sessions:{tenant}` in Redis, removes
every session and publishes each user id on the gateways' revoke channel
(`{redis.token_store.namespace}:kick`) so open sockets are closed. The response carries
the number of `(user, device)` pairs kicked.

---

## 4. What you implement

These are left to you **on purpose**, because they are tightly coupled to your business:

| You build | Why it's on your side | Interface |
|---|---|---|
| Signup / login | Every product differs | Issue a token (section 1) |
| Display name, avatar | The data lives in your user table | `ProfileProvider` |
| Friend / group membership | Your business rules | Validate before send, or use a hook |
| Who may message whom | Same as above | `PreSend` hook |
| Content moderation | Compliance differs by region | `PreSend` hook |

Hooks are **synchronous interceptors**: Flare calls your endpoint at key points (such as
`pre_send`) and you allow or reject. A rejected message is neither stored nor delivered.

Three registration methods are available — config file, dynamic API (database), or config
centre; transports are gRPC, WebHook or a local plugin. See
[`flare-capability/README.md`](../flare-capability/README.md).

Writing a gRPC hook plugin: [`docs/HOOK-PLUGIN-CONTRACT.md`](./HOOK-PLUGIN-CONTRACT.md)
is the wire contract — the four operations that actually reach a remote plugin,
the protobuf payload types, and what `pre_send` must return when it denies.
Runnable references: [`examples/hook_rate_limit.rs`](../examples/hook_rate_limit.rs)
and [`examples/hook_audit_log.rs`](../examples/hook_audit_log.rs).

> Hooks have a timeout (5 s by default), so a dead endpoint of yours won't drag the whole
> message path down with it — but **whether a timeout allows or rejects depends on how you
> configure it**, and that is worth confirming before production.

### Business integration settings

A business system that runs on Core reaches it through generic contracts only; Core names no
business service, event or conversation type. The deployment states the business side:

| Setting | What it grants |
|---|---|
| `FLARE_CORE_TRUSTED_INTEGRATION_PRINCIPALS` | Comma-separated signed `Service` actors trusted to operate on any message of their tenant for a user (recall, edit, delete), purge a conversation's history, revoke a user's identity sessions, send system messages and notifications without the user PreSend, create conversations by `external_key`, notify user inboxes and send realtime wake-ups (table below). Empty (default): none. |
| `FLARE_CORE_EXTERNAL_ROSTER_BUSINESS_TYPES` | Comma-separated conversation `business_type`s whose rosters the business system manages; their identity views are disclosed only as `FLARE_CORE_CONVERSATION_ROSTER_POLICY_GRPC_URL` allows. Empty (default): none. |
| `FLARE_CORE_MESSAGE_INGEST_HOOKS_CONFIG` | Path of the business system's own Hook registration file. Core ships only the empty `hooks.core.toml`. |
| `FLARE_CORE_APPLICATION_TOKEN_KEYS` / `FLARE_CORE_APPLICATION_TOKEN_KEYS_FILE` | Per-application Ed25519 public keys that verify end-user tokens locally (Route C in section 1). Unset: not used. |

Every entry point below takes a Cell-signed `Service` context (`x-flare-ctx`) whose actor is
listed in `FLARE_CORE_TRUSTED_INTEGRATION_PRINCIPALS`; the tenant comes from the signature only,
never from the body or caller metadata.

| Need | Call | Rules |
|---|---|---|
| Create or get a conversation by business key | `flare.conversation.v1.ConversationManageService.CreateConversation` with `external_key` | GROUP, SYSTEM or CUSTOMER only; at most 128 printable bytes. One key, one conversation of the tenant: the first call creates it, later calls return it and add any missing participants. The id is the type's CID derivation of the key (a group's is `generate_group_conversation_id(key)` and its `channel_id` is the key). Not combinable with `attributes["conversation_id"]`. Without `external_key` the call keeps its old rules. |
| Notice to users who have no conversation | `flare.message.v1.NotificationService.SendNotification` (Message Ingest) | 1..=1000 `user_ids`; one Notification per recipient to `inbox:<user_id>`, sent by `sender_id` (default: the signed actor). Delivered online and to offline push by `show_badge` / `play_sound`; it takes no conversation seq, never enters the conversation list and is not kept for sync (`persistent` and `show_in_list` are forced off). `idempotency_key` folds a retry into the first message per inbox. The answer lists each recipient's `message_id` or error. |
| Stored fact in a conversation | `flare.message.v1.MessageSendService.SendSystemMessage` | `message.source = SYSTEM`, `message_type = SYSTEM`, a non-empty `sender_id`; no user PreSend. |
| Realtime wake-up | `flare.capability.v1.RealtimeService.Deliver` (Capability) | `users` (1..=1000 unique ids) or `conversation_id` (its active members, at most 1000; more is `FAILED_PRECONDITION`). `namespace` and `packet_type` are lowercase `[a-z][a-z0-9._-]*`, at most 64 bytes, `flare.` is reserved; `payload` is opaque, at most 6 KiB; `ttl_ms` 1..=120000. Clients receive `DataPacket.capability` with `capability_id = namespace`, `correlation_id` and `attributes["delivery_id"]` the returned `delivery_id`, and `attributes["conversation_id"]` for a conversation audience. Online only, never stored, at most once. Capability needs `FLARE_CORE_PLUGIN_REALTIME_PUSH_URL`, `FLARE_CORE_PLUGIN_RESOURCE_CONVERSATION_URL` and the Cell keys; without them the call answers `UNAVAILABLE`. |
| End a user's sessions | `flare.auth_revoke.v1.AuthRevocationService.RevokeIdentitySessions` (Online) | Kicks the sessions' connections; revoked `sid`s are refused at admission. |
| Purge or clear history | `ConversationManageService.PurgeConversationHistory` / `ClearConversationHistory` | As before. |

> Don't want to build these? Identity and IM business features (friends, group governance,
> moments) exist as a commercial layer speaking the same protocol; the interfaces above do
> not change.

---

## 5. End-to-end encryption

The open-source part ships the E2EE pipeline plus a reference implementation:

```bash
# The example lives in the sibling repo — the client SDK owns the E2EE surface.
cd ../flare-im-core-engine
cargo run --example e2ee_demo --features "lifecycle-sqlite e2ee"
```

The demo prints its evidence in Chinese; this is what a successful run looks like:

```
服务端可读文本  : "[Encrypted message]"     # server-visible text
服务端载荷      : 323 字节密文              # server payload: ciphertext only
明文是否泄漏    : 否 ✅                     # plaintext leaked: no
Bob 解出        : 见面地点改到中山路 42 号   # recovered by the key holder, byte-identical
第三方解密      : 失败 ✅                   # third-party decrypt: failed
```

The architecture is **cryptography-agnostic**: `ContentEncryptionInterceptor` swaps
plaintext for a ciphertext envelope, and the actual algorithm comes from an injected
`ContentCodec`. The bundled `X25519AeadCodec` (X25519 + HKDF + XChaCha20-Poly1305) is a
usable reference implementation and a template for writing your own.

**It does not do** forward secrecy (Double Ratchet), multi-device key sync, or public-key
distribution and rotation. Those belong to key management — the interface is
`E2eeKeyManager`, and it has to be bound to your identity system.

---

## 6. When something goes wrong

| Symptom | Usually means |
|---|---|
| Connection reports "negotiation timeout" | **Token validation failed** (secret or issuer mismatch), not a network problem — check the gateway log for `Token validation failed` |
| 401 | Same as above, or an expired token |
| Message sent but not received | The conversation wasn't established, or a `PreSend` hook rejected it |
| A service won't start | `./scripts/check_services.sh` points at whichever dependency isn't ready |

Suggested order: `check_services.sh` → gateway log → `smoke_opensource.sh` (if that
passes, the problem is on your integration side, not in Flare).

---

## License

Apache-2.0. Commercial use and closed-source distribution are both fine; keep the
copyright notice.
