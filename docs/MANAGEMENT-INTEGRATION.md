# Build a management interface for Core

**English** · [中文](./MANAGEMENT-INTEGRATION.zh-CN.md)

Your backend authenticates staff, authorizes each operation and records the actor and reason. It calls `flare-admin-gateway` for staff operations. A separate workload calls Capability over gRPC to provision applications and publish their token verification keys. Place both entry points on trusted networks and protect credential-bearing requests with TLS.

## 1. Register a staff issuer

Generate a dedicated Ed25519 key pair. Keep the private key on your signing backend and mount only its public PEM in the gateway. For the example below, run these commands from the repository root.

```bash
umask 077
keys=$(mktemp -d)
openssl genpkey -algorithm Ed25519 -out "$keys/staff.pem"
openssl pkey -in "$keys/staff.pem" -pubout -out "$keys/staff.pub.pem"
```

Add the following entry to your deployment configuration for the [management gateway](../config/services/flare-admin-gateway.toml). Replace `/absolute/path` with the mounted directory. Keep any existing issuers in the array when overriding it.

```toml
[[services.admin_gateway.issuers]]
kid = "sample-staff-1"
public_key = "file:/absolute/path/staff.pub.pem"
permission_prefixes = ["core:gateway:read"]
apps = ["sample-app"]
deployment_scope = false
```

`kid` selects one registered public key. Keys and IDs must be distinct. Prefix grants are literal prefixes such as `core:gateway:`. `apps` lists allowed application IDs or uses `['*']` alone. Set `deployment_scope = true` only for an issuer authorized for deployment operations.

For rotation, add a new `kid` and key with the intended grants and roll out the registry to every gateway before signing with it. Keep the previous entry until all contexts it issued have expired, at most 60 seconds after the last issuance. Then remove that entry and roll out the registry again. For a compromised key, remove its entry and roll out immediately. The gateway loads this registry at startup.

## 2. Authorize the actual route

Read `/api-doc/openapi.json` on the management gateway for the deployed catalog. Each exposed operation comes from one `flare.gateway.v1.route` entry for its audience and HTTP binding. Use `x-audience`, `x-permission` and `x-scope` from that entry, plus `x-audit-reason-required` and `x-idempotency-required`. `GET /api/v1/admin/gateway/routes` lists mounted staff routes and the descriptor digest for identifying the deployed catalog.

- `staff` uses role-derived permission codes. Resolve placeholders in the permission from the bound path fields, then check the resulting code against the actor's grant. `service` uses API key scopes and `user` has no route permission code.
- `app` requires the concrete `app_id`. It must match the authorized application and any application selector declared by the route. `deployment` requires an empty signed `app_id`, absent `tenant_id` and a deployment grant on the issuer. A route may take a target application as an operation argument under deployment authority.
- For a required audit reason, include the validated reason in the signed `reason` claim. For a required `Idempotency-Key`, reuse the same key when retrying the same command. The service owns the command receipt.

## 3. Sign and send the staff context

Send one `x-flare-ctx` header with a compact JWT. Use Ed25519 (`alg: EdDSA`) and put the registered `kid` in the protected JWT header. The [example issuer](../flare-admin-gateway/examples/staff_issuer.rs) uses the runtime's `SignedContextSigner::sign_http`.

| Claims | Values |
| --- | --- |
| `iss`, `aud`, `token_use` | `flare-internal`, `flare-core-management`, `staff_http_context` |
| `sub`, `actor_type`, `actor_id`, `roles` | Set `actor_type` to `staff`, make `sub` equal to the authenticated `actor_id`, and include the `roles` array (which may be empty). |
| `app_id`, `permission`, `request_id` | Bind the application scope, the exact resolved permission and the request correlation ID. |
| `http_method`, `http_path` | Sign the uppercase method and concrete path as Core receives them after proxy rewriting. Omit the origin, query and fragment. |
| `iat`, `exp`, `jti` | Use Unix seconds, a lifetime of at most 60 seconds, and a UUID for `jti`. Keep clocks synchronized. |
| `reason`, `perm_version`, `trace_id` | Include the audit reason when required. The authorization revision and trace ID may accompany the request. |

The management gateway verifies the signature, purpose, audience, expiry, HTTP target and issuer grants. It selects the RPC from its descriptor and signs a new internal context with the route's resolved permission. Configure the gateway's separate `rpc_signing_key` and publish its public key under `admin-gateway` in the receiving services' internal key sets. The runtime's tonic verification layer (`RpcContextLayer`) verifies that key, purpose and audience, then re-evaluates the actual RPC's exposure, permission, application and audit requirements against its input. See the [Core wiring](../crates/flare-im-core-service-kit/src/staff_context.rs).

With the example issuer registered, call the app-scoped auth check on a local gateway. The response echoes the verified actor, application, permission and request ID.

```bash
RUSTC_WRAPPER= cargo run -q -p flare-admin-gateway --example staff_issuer -- \
  "file:$keys/staff.pem" sample-staff-1 sample-app |
  curl --fail --silent --show-error --header @- http://127.0.0.1:50051/api/v1/admin/auth/check |
  jq -e '.data | .actor_id == "sample-reader" and .app_id == "sample-app" and
    .permission == "core:gateway:read" and .request_id == "sample-request"'
```

## 4. Provision an application through Capability

Generate distinct workload and application signing keys.

```bash
openssl genpkey -algorithm Ed25519 -out "$keys/control.pem"
openssl genpkey -algorithm Ed25519 -out "$keys/app.pem"
openssl pkey -in "$keys/control.pem" -pubout -out "$keys/control.pub.pem"
```

Register the workload in the [Capability configuration](../config/services/flare-capability.toml).

```toml
[[services.capability.control_issuers]]
issuer = "sample-control"
public_key = "file:/absolute/path/control.pub.pem"

[[services.capability.control_issuers.grants]]
subject = "sample-provisioner"
audience = "flare-core-projection"
operations = ["/flare.control.v1.AppProjectionService/UpsertApp"]
apps = ["sample-app"]
deployment_scope = false

[[services.capability.control_issuers.grants]]
subject = "sample-provisioner"
audience = "flare-core-application-token-publisher"
operations = ["/flare.control.v1.ApplicationTokenProjectionService/RegisterVerificationKey"]
apps = ["sample-app"]
deployment_scope = false
```

The workload sends an Ed25519 `authorization: Bearer` ticket with `token_use=control`, the registered subject, operation audience and target `app_id`. Each ticket lasts at most 60 seconds. `AppProjectionService.UpsertApp` applies desired state at a monotonically increasing version. Retrying the same version returns the current version. Keep one version owner per application. `ApplicationTokenProjectionService.RegisterVerificationKey` publishes the raw 32-byte Ed25519 public key for the application, issuer and `kid`, along with the token audience and purpose. Core gateways observe changes through Capability Snapshot + Watch before they accept a new signing key.

For application token rotation, publish a new `kid`, allow overlapping validation, and then retire the old one with `RetireVerificationKey` after its last tokens expire. Grant that RPC explicitly to the workload that performs retirement. Registration cannot replace an existing key or reuse a retired `kid` for the same application and issuer.

On a running Core stack, use the [CLI](../tools/flare-dev-app/src/main.rs) to project an active application, register its key, and sign a five-minute test access token. The CLI prints the token to stdout and reports gRPC acknowledgements on stderr. Run it for a dedicated development application with its own signing key.

```bash
RUSTC_WRAPPER= cargo run -q -p flare-dev-app -- http://127.0.0.1:50110 \
  sample-control sample-provisioner "file:$keys/control.pem" \
  sample-app 1 "file:$keys/app.pem" sample-app-1 sample-user > "$keys/access.jwt"
```

For a live check, enable `services.api_gateway.capability_dispatch` and configure `services.api_gateway.application_tokens.signing_key` with the gateway subscriber's own key reference. In Capability, register that workload under issuer `flare-core-token-reader` with subject `flare-api-gateway`, audience `flare-core-application-token-material`, operations `/flare.control.v1.ApplicationTokenMaterialService/Snapshot` and `/flare.control.v1.ApplicationTokenMaterialService/Watch`, `apps = ["*"]` and `deployment_scope = true`. Preserve any existing subscriber grants. The smoke check uses `curl` and `jq` to verify that the Core API rejects an anonymous request and serves the capabilities response with the new token after key propagation.

```bash
./scripts/smoke_dev_app.sh http://127.0.0.1:50050 http://127.0.0.1:50110 \
  sample-control sample-provisioner "file:$keys/control.pem" \
  sample-app 1 "file:$keys/app.pem" sample-app-1 sample-user
```

See the [smoke check](../scripts/smoke_dev_app.sh) and the [application token contract](AUTH-TOKEN-ISSUANCE.md) for the separate application credential exchange and refresh flow.
