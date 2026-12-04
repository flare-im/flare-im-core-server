# Core management API

The private Core Admin Gateway serves its descriptor-generated OpenAPI document at `GET /api-doc/openapi.json`. The document lists each method, path, verified permission and scope, required request headers, and request and response schemas. Run the gateway's `admin_openapi` example to export the same document offline.

Clients sign the exact request method and canonical Core path with a registered issuer. Application routes use the concrete application in the assertion. Deployment routes run under `/api/v1/admin/deployment/` and require a deployment grant on the issuer. See [Core management credentials](SEC02-console-control-auth.md).

## Reads

- Conversation, presence, device, push, capability and media inventory details come from their owning services. Query RPCs may use HTTP POST for a structured filter.
- The message detail route returns stored content and attachment descriptors. To download an attachment, fetch a fresh short-lived URL from `GET /api/v1/admin/messages/{message_id}/attachments/{attachment_id}`. Media checks the message, the attachment, the application and current visibility before signing.
- The write-path ledger query requires a message or conversation identifier or an explicit status, failure or time filter. It returns the recorded stages from broker acceptance through archive, storage, WAL cleanup and acknowledgement.
- Media inventory lists registered application assets and their reference counts. It uses a file cursor for continuation. A fresh media URL must be requested for each preview or download.
- Gateway inspection exposes six descriptor-backed reads. Configuration output includes the listen address and sanitized service metadata.

## Commands

Commands document their audit and idempotency requirements in OpenAPI. Send `X-Audit-Reason` as percent-encoded UTF-8 and reuse the same `Idempotency-Key` for a retry of the same input. The owning service records the write and evidence. A reused key with different inputs returns a conflict.

- Online records the original physical connections for a kick. A retry never expands that selection to newer connections.
- Hook configuration changes update the configuration version with the write. A deployment Hook probe is a synchronous diagnostic. It requires an audit reason and does not promise an idempotent response.
- An object ACL replaces the specified asset's explicit application user read grants. The route accepts up to 128 `user:<id>` principals with `read` access. An empty list removes explicit grants.
- Orphan cleanup requires `dry_run: false`. The first accepted request fixes the set of candidates. Media rechecks the asset's eligibility before deletion.
- Staff image uploads use presigned single or multipart PUT requests. The upload policy is application scoped. After signing and uploading the bytes, complete the upload so Media can validate and register the image.
- Plugin invocation routes bind the permission named in the path. Capability checks the manifest and the current application binding. Plugin package management starts with a presigned staging URL and registers a digest-checked reference. See [staging requirements](../README.md#plugin-package-registration-requirements).
