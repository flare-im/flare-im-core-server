# Core application token issuance, refresh and validation

Core HTTP, WebSocket and QUIC use the same application token. The authority publishes
application-bound public keys and revocations. The gateways verify signature, issuer, app,
audience, token purpose, expiry and revocation locally.

## Exchange a business session

1. Your backend validates its opaque session and identifies the user, application and device.
2. It calls `POST /api/v1/auth/tokens` with JSON fields `app_id`, `app_secret`, `user_id` and optionally `device_id`.
3. It returns the application token to the client. The client uses the same token on the Core
   connection and as an `Authorization: Bearer` credential on HTTPS requests.

Keep issuance credentials and signing private keys on the server.

Capability publishes the configured exchange verification key when the application is opened through
`AppProjectionService.UpsertApp`. For an existing app or a key rotation, publish the app-scoped public
key through `ApplicationTokenProjectionService.RegisterVerificationKey` before switching the private
key and `key_generation`. Keep the previous key published until its tokens expire, then retire it.
Exchange and refresh require a published, matching key. When a replica has a fresh snapshot that
predates publication, it can wait up to three seconds for the existing Watch to deliver the key.

## Refresh and revocation

A business backend can revalidate its session and issue a fresh application token. The exchange also returns a rotating refresh credential. Submit it as
`refresh_token` in the JSON body of `POST /api/v1/auth/tokens/refresh`. The gateways receive revocations
through Snapshot + Watch. Every Watch confirms the version within 20 seconds. An initial or
stale snapshot returns a retryable HTTP 503 after the applicable readiness or freshness check.

To revoke an application's tokens for one user, submit `app_id`, `app_secret` and `user_id` to
`POST /api/v1/auth/revoke`.

See the [gateway authentication contract](../flare-api-gateway/README.md#application-tokens-and-issuer-snapshots).
