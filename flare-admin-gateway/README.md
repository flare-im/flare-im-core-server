# Flare Admin Gateway

English · [中文](README.zh-CN.md)

`flare-admin-gateway` is the internal management API entry point of Flare IM Core. It only provides a secure API boundary, a typed HTTP facade, audit-context validation, and read-only operational snapshots. It does not provide an admin console UI, business administrators, role approvals, or a menu system.

The gateway mounts its management routes from the shared protobuf descriptors. Services implement the owning RPCs, and `bootstrap/config.rs` loads the deployment's signer registry.

## Boundary

The Core public integration contracts are:

| Contract | Responsibility |
| --- | --- |
| User and business-backend API | `flare-api-gateway` exposes messages, conversations, presence and media. |
| Management API and management route catalog | `flare-admin-gateway` exposes auditable management operations. The generated catalog lists route scopes and permission codes. |
| Control-plane gRPC | Workloads provision applications, credentials and signing keys through idempotent desired-state projection using workload service tickets. |

Operators build their own console and manage staff identities, roles, and approvals. Core publishes the permission vocabulary and staff-context format for that integration.

For production deployment, it is recommended to place `flare-admin-gateway` behind an internal network, VPN, mTLS, or a service mesh policy, and not share the public exposure surface with the public gateway.

## Management endpoints

The gateway publishes its OpenAPI document at `/api-doc/openapi.json`. The six inspection operations are declared by `flare.gateway.v1.GatewayInspectService`. `GET /api/v1/admin/gateway/routes` returns the descriptor-backed routes and the descriptor digest.

```http
GET  /api/v1/admin/hooks
POST /api/v1/admin/hooks
GET  /api/v1/admin/hooks/{hook_id}
PUT  /api/v1/admin/hooks/{hook_id}
DELETE /api/v1/admin/hooks/{hook_id}
PUT  /api/v1/admin/hooks/{hook_id}/status
GET  /api/v1/admin/hooks/{hook_id}/statistics
GET  /api/v1/admin/hooks/{hook_id}/executions
GET  /api/v1/admin/deployment/hooks
POST /api/v1/admin/deployment/hooks
GET  /api/v1/admin/deployment/hooks/points
GET  /api/v1/admin/deployment/hooks/profiles
POST /api/v1/admin/deployment/hooks/test
GET  /api/v1/admin/deployment/hooks/{hook_id}
PUT  /api/v1/admin/deployment/hooks/{hook_id}
DELETE /api/v1/admin/deployment/hooks/{hook_id}
GET  /api/v1/admin/deployment/hooks/{hook_id}/executions
GET  /api/v1/admin/deployment/hooks/{hook_id}/statistics
PUT  /api/v1/admin/deployment/hooks/{hook_id}/status
GET  /api/v1/admin/deployment/plugin-registry/deployments
POST /api/v1/admin/deployment/plugin-registry/deployments
PUT  /api/v1/admin/deployment/plugin-registry/dev-apps/{app_id}
GET  /api/v1/admin/deployment/plugin-registry/versions
GET  /api/v1/admin/deployment/plugin-registry/versions/{plugin_id}/{version}
PUT  /api/v1/admin/deployment/plugin-registry/versions/{plugin_id}/{version}/state
GET  /api/v1/admin/plugin-registry/bindings/{binding_id}/config
PUT  /api/v1/admin/plugin-registry/bindings/{binding_id}/config
POST /api/v1/admin/plugin-registry/dev
GET  /api/v1/admin/plugin-registry/status
GET  /api/v1/admin/medias/bucket
GET /api/v1/admin/medias/upload-policy
POST /api/v1/admin/medias/uploads/initiate
GET /api/v1/admin/medias/uploads/{upload_id}
POST /api/v1/admin/medias/uploads/presign-parts
POST /api/v1/admin/medias/uploads/commit-parts
POST /api/v1/admin/medias/uploads/complete
POST /api/v1/admin/medias/uploads/abort
GET /api/v1/admin/medias/files/{file_id}/url
GET  /api/v1/admin/medias/objects
POST /api/v1/admin/medias/cleanup-orphaned-assets
POST /api/v1/admin/medias/object-acl
```

The conversation, session, kick, app runtime, capability, plugin, hook and media routes are described in [docs/admin-api.md](../docs/admin-api.md).

Locally it listens on `0.0.0.0:50051` by default, and its configuration file is `config/services/flare-admin-gateway.toml`.

## API docs


## Authentication boundary

The target management interface accepts exactly one `x-flare-ctx` staff context per request. The gateway trusts only the deployment's issuer registry, configured under `services.admin_gateway.issuers[]`. Each entry binds a `kid` to a public key, allowed permission prefixes, allowed applications, and permission to sign deployment-scoped requests.

The caller signs the HTTP method, path, application, route permission code, request ID and expiry (at most 60 seconds). Include the audit reason when the route requires one. The gateway verifies the signature, issuer grants and the route's requirements for the `app` or `deployment` scope. Core services verify the signed context again for the receiving method. Follow the generated route catalog for audit reasons and idempotency keys. The receiving service deduplicates commands in the same transaction as the business write.

The endpoint list above describes the current implementation. See the [current management API reference](../docs/admin-api.md) for its request and deployment settings.

## Message write-path ledger query

`POST /api/v1/admin/messages/write-ledger/query` is used to troubleshoot the write status of a message from broker-accepted through archive/storage/WAL/ACK. This endpoint is a read-only internal operations API scoped to the application in the staff context, and the request body must include at least one of `server_id`, `conversation_id`, `write_state`, `failed_only=true`, or `updated_after/updated_before`, to avoid accidentally triggering a large table scan.

Example:

```json
{
  "conversation_id": "conv-1",
  "failed_only": true,
  "updated_after": 1700000000,
  "limit": 100
}
```

Typical `write_state` values include `broker_accepted`, `archive_persisted`, `storage_persisted`, `wal_cleaned`, `ack_published`, as well as failure states such as `wal_cleanup_failed` and `ack_publish_failed`.

### Uploading plugin packages

Use `POST /api/v1/admin/deployment/plugin-registry/uploads` to obtain a
presigned PUT URL. Upload the package to that URL using the returned headers, then call
`POST /api/v1/admin/deployment/plugin-registry/versions` with the package
reference. Registration requires an audit reason and an idempotency key.
Configure the external HTTP issuer and the Core gateway's downstream signing
key. See the [staging deployment requirements](../README.md#plugin-package-registration-requirements).

Plugin invocation routes are generated from `PluginInvocationAdminService`. Use the generated OpenAPI document at `/api-doc/openapi.json`.
