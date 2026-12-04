# Flare IM Core

English · [Simplified Chinese](README.zh-CN.md)

**Self-hosted, production-grade IM backend.** Reliable message delivery, multi-device
sync, offline push, end-to-end encryption — the parts you would rather not write
again, already written and auditable.

```bash
git clone … && cd flare-im-core-server
docker compose -f deploy/docker-compose.yml -f deploy/docker-compose.nats.yml up -d
./scripts/start_server.sh && ./scripts/smoke_opensource.sh
```

```
✓ Open-source stack is self-sufficient: 6/6 passed (no commercial components involved)
```

That last command runs six real end-to-end cases (send + persist, event bus, full
operation surface, unread regression, RTC room join, end-to-end encryption). Exit code 0
means all passed — you don't have to read the docs first to find out whether it works.

The same suite runs against a full stack every night in CI (the Nightly E2E badge below).
So "6/6 passed" is not a screenshot from one lucky run; it is a claim that gets
re-verified daily.

[![Nightly E2E](https://github.com/flare-im/flare-im-core-server/actions/workflows/nightly-e2e.yml/badge.svg)](https://github.com/flare-im/flare-im-core-server/actions/workflows/nightly-e2e.yml)
[![License: Apache-2.0](https://img.shields.io/badge/License-Apache--2.0-blue.svg)](LICENSE)
[![Rust](https://img.shields.io/badge/rust-1.94.1%2B-orange.svg)](https://www.rust-lang.org/)

![DDD/CQRS](https://img.shields.io/badge/Pattern-DDD%20%2B%20CQRS-9C27B0)
![Event Driven](https://img.shields.io/badge/Event%20Driven-JetStream%20%7C%20Kafka-2196F3)
![Reliability](https://img.shields.io/badge/Reliability-WAL%20%2B%20Ledger-4CAF50)
![Sync](https://img.shields.io/badge/Sync-seq%20%2F%20cursor-FF9800)

> **Getting started**: [QUICKSTART.md](./docs/QUICKSTART.md) (five minutes, ends with a
> self-check) → [INTEGRATION.md](./docs/INTEGRATION.md) (wire it into your own product:
> identity, clients, deployment, E2EE)

## Why use it

- **Messages don't get lost.** Server message ID + client idempotency ID + per-conversation
  seq + send-side WAL + broker ack + storage idempotency + write ledger. Every hop leaves a
  trace you can query — this is not "trust us, it's reliable".
- **Sending doesn't block.** The ACK returns at the broker-accepted boundary; storage and
  push converge asynchronously. Users wait for enqueue, not for fsync.
- **E2EE you can actually demo.** `cargo run --example e2ee_demo` (in the sibling repo `flare-im-core-engine`) prints, on the spot, that
  the server only ever sees 323 bytes of ciphertext, that the plaintext never leaked, and
  that a third party fails to decrypt.
- **Self-hostable and auditable.** Rust, Apache-2.0, protocol and core both in the repo —
  not a box you can only trust.
- **6 platform SDKs + 207 UI components.** TypeScript (shared by Web / Tauri / Electron),
  Swift, Kotlin, Dart, HarmonyOS ArkTS / Cangjie — all generated from one `sdk-spec`.

## Where does my code go

```mermaid
flowchart TB
    subgraph yours["~ What you implement"]
        auth["Identity<br/>signup / login / issue token"]
        rules["Business rules<br/>who may message whom · moderation"]
        profile["User profile<br/>display name / avatar"]
    end

    subgraph client["✓ Open source: client"]
        ui["flare-im-design<br/>207 UI components · 4 platforms"]
        sdk["Platform SDKs<br/>TS / Swift / Kotlin / Dart / ArkTS"]
        engine["flare-im-core-sdk<br/>Rust client engine<br/>send queue · local store · sync · E2EE"]
    end

    subgraph server["✓ Open source: server"]
        gw["Gateway<br/>long connection · token validation"]
        core["flare-im-core<br/>orchestration · conversations · sync · push · media"]
        store[("PostgreSQL<br/>NATS / Consul")]
    end

    auth -. "issues JWT" .-> gw
    rules -. "hook callbacks" .-> core
    profile -. "ProfileProvider" .-> engine

    ui --> sdk --> engine
    engine -- "QUIC / WebSocket" --> gw --> core --> store

    classDef mine fill:#FFF3CD,stroke:#E0A800,color:#000
    classDef oss fill:#D4EDDA,stroke:#28A745,color:#000
    class auth,rules,profile mine
    class ui,sdk,engine,gw,core,store oss
```

**Green is ready to use; the three yellow boxes are yours to wire.** Only "issue a token"
is mandatory — skip the other two and it still runs, you just won't have display names or
send-permission checks. See [INTEGRATION.md](./docs/INTEGRATION.md).

## On the boundary: no identity system included

The yellow boxes above are a deliberate split, not an omission. Every product's identity
system looks different; bundling one would be a burden rather than a gift.

Core HTTP and long-lived connections accept the same **application token**. Both gateways
verify it locally against the issuer's versioned public keys and revocations.

If your product uses opaque sessions, validate the session in your own backend and exchange it
there for a Core application token. Give clients the application token and keep exchange
credentials and signing keys on the server. See [token issuance](docs/AUTH-TOKEN-ISSUANCE.md).

Business rules work the same way: a `message.pre_send` hook can allow, reject or rewrite a
message before it is stored. The runtime is `crates/flare-im-core-hooks`.

This is the same "bring your own identity" model as Sendbird or Twilio Conversations —
the difference being that Flare is self-hostable and its protocol and core are auditable.
Details in [GOVERNANCE.md](.github/GOVERNANCE.md).

## Core boundary

![Target Core Server boundary: business systems enter through the api-gateway, hooks, CapabilityService and the admin-gateway; the core holds access, the message write path, conversations and sync, delivery, media and extensions over shared contract crates and infrastructure](docs/assets/core-server-boundary.png)

Core Server is the authority for membership, visibility, final ordering and durable ACKs. Business systems keep their own rules and results and reach the core only through four entry points; none of them takes part in seq assignment, archiving or ACK decisions.

Every change to Core Server keeps to these rules:

- **No business vocabulary.** No friend, group role, business reason code, business event type or business service name lives in core source, DDL or wire contracts. Trusted callers come from deployment configuration.
- **Business reaches the core only through generic contracts.** Typed gRPC writes (conversations, participants, system messages, inbox notifications, realtime wake-ups through `RealtimeService` and `im.realtime.deliver`, media), hooks that run synchronously in ingest, roster policy, capability plugins and business resource authorities registered by namespace (`FLARE_CORE_PLUGIN_RESOURCE_AUTHORITIES`), which serve plugin reads Core routes without knowing them. Business systems never read core storage, and the core never reads theirs.
- **One write path.** Send → Ingest → WAL → main stream → fan-out → storage, projection, push. Hooks and capabilities never take part in seq, archiving or ACK.
- **Core contract names carry `core`.** Shared crates are named `flare-im-core-*`, so business contracts can use `flare-im-*` without colliding.
- **Service addresses are generic (contracts §6 H2, D17).** The access-point model Core publishes may carry a per-namespace service address table beside the Core API, WebSocket, QUIC and media addresses. Core stores and delivers it as namespace → address group, with the same endpoint switching, `ipHints` and pinning as its own entries; it never interprets what a namespace serves, and no business service name appears in Core source or wire contracts.

The open-source Core boundary defines three public integration contracts:

| Contract | Intended use |
| --- | --- |
| User and business-backend API | Users and service backends access messages, conversations, presence and media through `flare-api-gateway`. |
| Management API and management route catalog | Operators use `flare-admin-gateway`. The generated catalog documents routes, scopes and permission codes. The gateway accepts staff contexts only from issuers in the deployment's issuer registry. Each entry identifies a key and its allowed permission prefixes, applications and deployment-wide scope. |
| Control-plane gRPC | Workloads provision applications, credentials and signing keys through idempotent desired-state projection, authenticated with workload service tickets. |

The Core distribution includes the gateways, the shared gateway toolkit, these contracts, a guide to building a console and a CLI for basic provisioning. Operators build their own console and own staff identities, roles and approvals. The [management gateway boundary](flare-admin-gateway/README.md#boundary) describes the integration.

### Plugin package registration requirements

Enable `services.capability.plugin.package_registration_enabled` and set
`package_staging` to a configured `resources.object_storage` entry. Use a private,
S3-compatible bucket with a lifecycle rule for the `plugin-packages/` prefix.
When clients use a different S3 origin, set `package_staging_public_endpoint` to
that origin. Core's local deployment does not install a staging store.

Without registration enabled, requests return 503
`CORE_PLUGIN_PACKAGE_REGISTRATION_UNAVAILABLE`. Retry after deployment
configuration changes. A temporary staging-store failure returns 503
`CORE_PLUGIN_PACKAGE_STAGING_UNAVAILABLE` and can be retried with backoff.
Enabling registration without a valid staging resource is a startup configuration error.

## Service topology

```mermaid
flowchart LR
    SDK["IM SDK / client"] --> SGW["flare-signaling/gateway<br/>long connection"]
    ThirdParty["business service / backend / 3rd party"] --> CGW["flare-api-gateway<br/>HTTP typed facade"]
    Admin["admin console / ops"] --> AGW["flare-admin-gateway<br/>admin facade"]

    SGW --> Route["flare-signaling/route<br/>routing"]
    SGW --> Online["flare-signaling/online<br/>presence"]
    CGW -- "send" --> Ingest["flare-message-ingest"]
    CGW -- "actions/events" --> Orchestrator["flare-orchestrator<br/>events &amp; main fanout"]
    CGW --> Conversation["flare-conversation"]
    CGW --> Media["flare-media"]
    AGW --> StorageReader["flare-storage/reader"]

    Route -- "send frame" --> Ingest
    Route -- "event/action frame" --> Orchestrator
    Ingest --> Capability["flare-capability<br/>hooks / plugins"]
    Orchestrator --> Capability
    Ingest --> MQMain["flare.im.message.main"]
    MQMain --> Fanout["main queue consumer<br/>splits storage &amp; push"]
    Fanout --> MQStorage["flare.im.message.storage"]
    Fanout --> MQPush["flare.im.push.events"]
    MQStorage --> StorageWriter["flare-storage/writer"]
    MQPush --> PushServer["flare-push/server"]
    PushServer --> PushWorker["flare-push/worker"]
    StorageWriter --> Postgres[("PostgreSQL / TimescaleDB")]
```

## Design principles

- **Business-neutral core.** Only messaging, conversations, seq, sync, push, presence,
  media, hooks and capabilities. Users, friends, group metadata and product rules come from
  your systems or plugins.
- **DDD + CQRS.** The domain layer holds invariants; the command path writes, the
  query/projection path serves reads.
- **Event-driven.** JetStream/Kafka is the asynchronous boundary between messaging, storage,
  push and conversation events, so the ingress layer never couples to storage.
- **Typed gRPC between services.** HTTP/OpenAPI exists for external parties, admin consoles
  and low-frequency backends — not for the hot path.
- **Observable.** tracing, Prometheus, Grafana, Loki, Tempo, message write ledger, MQ
  retry/DLQ topics.

## Documentation

| Document | What it answers |
|---|---|
| [QUICKSTART.md](./docs/QUICKSTART.md) | Get it running in five minutes and prove it works |
| [INTEGRATION.md](./docs/INTEGRATION.md) | Wire it into your product: identity, clients, deployment, E2EE |
| [GOVERNANCE.md](.github/GOVERNANCE.md) | What is open source, what is commercial, and why |
| [CONTRIBUTING.md](.github/CONTRIBUTING.md) | How to contribute |
| [SECURITY.md](.github/SECURITY.md) | Reporting vulnerabilities |

Chinese documentation for[README](./README.zh-CN.md) · [QUICKSTART](./docs/QUICKSTART.zh-CN.md) ·
[INTEGRATION](./docs/INTEGRATION.zh-CN.md)

## When you need identity and IM business features

Friends, group governance and moments are available as a commercial layer speaking the
same protocol — the interfaces above do not change. See [GOVERNANCE.md](.github/GOVERNANCE.md).

## License

Apache-2.0. Commercial use and closed-source distribution are both fine; keep the
copyright notice.

## Integration Entry Points

Use the [quickstart](docs/QUICKSTART.md) for the local message smoke check and the [integration guide](docs/INTEGRATION.md) when connecting a product. The [hook contract](docs/HOOK-PLUGIN-CONTRACT.md) covers messaging extensions.
