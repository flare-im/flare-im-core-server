# Core API gateway

English · [中文](README.zh-CN.md)

Serve the Core user and service audiences on the Core HTTP listener. The built-in descriptor set
defines route bindings, request limits, deadlines and audience policy. Fetch the generated contract
from `GET /api-doc/openapi.json`. `/health` reports liveness and `/readyz` reports the listener and
configured dependency checks. Configure the metrics listener on a private network.

## Application tokens and issuer snapshots

Core HTTP, WebSocket and QUIC verify the same application token locally. In a Core-only deployment,
Capability signs application tokens. Register its application-token material subscriber issuer under
`services.capability.control_issuers`. Give each gateway workload the
`flare-core-application-token-material` audience and only the `Snapshot` and `Watch` operations on
`flare.control.v1.ApplicationTokenMaterialService`. Configure the workload signing key in
`services.api_gateway.application_tokens.signing_key` and
`services.signaling_gateway.application_tokens.signing_key`.

Capability owns the verification projection in every deployment. An application-scoped
publisher registers each Ed25519 `kid` through `ApplicationTokenProjectionService` and
retires it after the overlap period. JWT lifetimes are at most one hour. Online forwards
session revocations into the same projection before applying the connection effects.

The service backend first validates its own session, then submits the app exchange credential and
verified identity to Core. [See the token exchange contract](../docs/AUTH-TOKEN-ISSUANCE.md).

When the first snapshot is loading, authenticated API calls return HTTP 503
`AUTH_MATERIAL_NOT_READY`. A watch without a confirmation for 60 seconds returns
`AUTH_MATERIAL_STALE`. The material age is observable as `gateway_auth_material_age_seconds`.

## Service accounts and media

Enable `services.api_gateway.platform` to admit API Keys. Register the subscriber workload with the
`flare-core-gateway-credentials` audience and the two operations on
`flare.control.v1.GatewayCredentialSnapshotService`. Keep the API Key pepper, workload signing key
and service-account context signing key distinct. Configure the CIDRs of the reverse proxies that
supply the request's client IP.

Call Media's `/api/v1/medias/uploads/initiate` with metadata. Upload the bytes to the returned
presigned object-store address, then call `/api/v1/medias/uploads/complete`. For multipart uploads,
request part URLs and commit each batch of completed parts before completing the session.

Staff operations use [the Core management gateway](../flare-admin-gateway/README.md).
