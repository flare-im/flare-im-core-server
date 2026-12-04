# Core management credentials

Core deployments register their own operators and workload identities. Staff HTTP requests and automated gRPC calls have separate credentials.

| Credential | Issuer | Receiver |
|---|---|---|
| Staff HTTP assertion | A signer in `services.admin_gateway.issuers` | Core Admin Gateway |
| Internal staff RPC context | Core Admin Gateway's dedicated `admin-gateway` key | The service named by the management route descriptor |
| Control workload ticket | A registered control-plane issuer | The targeted control gRPC service |

The Staff HTTP assertion is Ed25519, with audience `flare-core-management` and purpose `staff_http_context`. Use `SignedContextSigner::sign_http` with the method and the path the Core gateway will receive, including its `/api/v1/admin` prefix. The signed claims include the operator, application, permission, request ID and an expiry of at most 60 seconds. For deployment scope, the application and tenant are absent. The gateway also checks that the issuer's registration permits the route's permission and application or deployment scope. Its generated OpenAPI document lists the required permissions, reason and idempotency headers.

The Core gateway signs a separate RPC context from the verified request. The receiving service independently verifies the dedicated `admin-gateway` key, permission and application or deployment scope. It verifies resource ownership before reading or mutating state. Staff write evidence uses the verified operator and request ID, and the service records durable effects with its own writes.

Control-plane workers call gRPC directly with a workload ticket from a registered issuer. Ticket verification checks the intended audience, permitted operation and application scope. A worker that applies a projected change uses the established version and result checks of the receiving service. The Online workload's application disconnect verifies the target application and the projected application version. Plugin package registration additionally verifies the staged digest and package size.

See [the management API](admin-api.md) for route options and [the gateway configuration](../config/services/flare-admin-gateway.toml) for issuer and downstream key settings.
