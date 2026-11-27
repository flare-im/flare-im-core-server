# Flare IM Core Configuration

This directory is the single configuration root consumed by `flare-im-core-service-kit`.
The project is still deployed as separate microservice binaries; this directory only gives them one shared, typed configuration source.

## Load Order

`load_app_config_from_env()` resolves the root from `FLARE_CORE_CONFIG_PATH`, then falls back to `config`, `config.toml`, and `flare-im-core-server/config`.

For a directory root, TOML fragments are merged in this order:

1. `base.toml`
2. `shared/*.toml`
3. `services/*.toml`
4. `overrides/*.toml`
5. `environments/{FLARE_CORE_ENV}.toml`

Later layers override earlier layers recursively. The environment layer is intentionally narrow today: it only merges root `[mq]` and `[object_storage.*]`. Use `overrides/*.toml` for full service/runtime overlays.

String values may reference environment variables with `${ENV_VAR}`. Missing variables fail config loading instead of silently keeping placeholders; errors in the active environment overlay are fatal at startup.

## What Goes Where

| Need | Place |
| --- | --- |
| Shared infrastructure profiles | `base.toml`: `[redis.*]`, `[postgres.*]`, `[jetstream.*]`, `[kafka.*]`, `[object_storage.*]`, `[registry]`, `[logging]` |
| One service's stable runtime knobs | `services/<service>.toml`, under one `[services.<service_key>]` table |
| Local or deployment-specific full overlay | `overrides/*.toml`; keep secrets out of git |
| MQ/object-store environment examples | `environments/{FLARE_CORE_ENV}.toml` |
| Hook runtime profiles | `hooks.toml` plus `hooks.*.toml` profiles |

Service files use kebab-case names; TOML table keys keep snake_case.

## Service Index

| File | Table | Runtime package |
| --- | --- | --- |
| `flare-signaling-gateway.toml` | `[services.access_gateway]` | `flare-signaling-gateway` |
| `flare-admin-gateway.toml` | `[services.admin_gateway]` | `flare-admin-gateway` |
| `flare-api-gateway.toml` | `[services.api_gateway]` | `flare-api-gateway` |
| `flare-capability.toml` | `[services.capability]` | `flare-capability` |
| `flare-conversation.toml` | `[services.conversation]` | `flare-conversation` |
| `flare-media.toml` | `[services.media]` | `flare-media` |
| `flare-message-ingest.toml` | `[services.message_ingest]` | `flare-message-ingest` |
| `flare-orchestrator.toml` | `[services.message_orchestrator]` | `flare-orchestrator` |
| `flare-push-proxy.toml` | `[services.push_proxy]` | `flare-push-proxy` |
| `flare-push-server.toml` | `[services.push_server]` | `flare-push-server` |
| `flare-push-worker.toml` | `[services.push_worker]` | `flare-push-worker` |
| `flare-signaling-online.toml` | `[services.signaling_online]` | `flare-signaling-online` |
| `flare-signaling-route.toml` | `[services.signaling_route]` | `flare-signaling-route` |
| `flare-storage-reader.toml` | `[services.storage_reader]` | `flare-storage-reader` |
| `flare-storage-writer.toml` | `[services.storage_writer]` | `flare-storage-writer` |
| `flare-sync-orchestrator.toml` | `[services.sync_orchestrator]` | `flare-sync-orchestrator` |

## Runtime Overrides

Typed TOML owns stable service behavior: ports, profile references, subjects, WAL settings, hook paths, metrics endpoints, auth mode, and object-store/MQ profiles.

Environment variables are reserved for secrets and per-process operational tuning:

- `FLARE_CORE_API_GATEWAY_TOKEN_SECRET`, `FLARE_CORE_ACCESS_GATEWAY_TOKEN_SECRET` for end-user access tokens; `FLARE_CORE_INTERNAL_CTX_PUBLIC_KEY(S)` for the Cell-signed context (including the staff context the IM Server gateway admin partition signs for Admin Gateway); `FLARE_CORE_PLATFORM_PUBLIC_KEY` for the platform's worker and scheduler assertions (Capability and Online only)
- `FLARE_CORE_API_GATEWAY_TENANT_POLICY`, `FLARE_CORE_MESSAGE_INGEST_TENANT_POLICY` and the corresponding `*_TENANT_RUNTIME_POSTGRES_URL` overrides for data-plane tenant admission
- `FLARE_CORE_API_GATEWAY_GRPC_*`, `FLARE_CORE_ADMIN_GATEWAY_GRPC_*` for downstream HTTP gateway routes and static fallbacks
- `ACCESS_GATEWAY_*` for long-connection stability limits, delivery acknowledgement deadlines and auth-hook overrides
- `PUSH_WORKER_OFFLINE_*` for the offline delivery backend and outbox stream wiring; `PUSH_PROXY_DEVICE_TOKEN_*`, `PUSH_SERVER_DEVICE_TOKEN_*` and `PUSH_WORKER_DEVICE_TOKEN_*` must name one device binding registry
- `FLARE_CORE_PUSH_SERVER_PUSH_OFFLINE_GROUP_TOPIC` / `FLARE_CORE_PUSH_SERVER_PUSH_OFFLINE_BULK_TOPIC` and their `PUSH_WORKER_*` twins for the group and bulk offline lanes (defaults `flare.im.push.offline_group`, `flare.im.push.offline_bulk`); `PUSH_WORKER_{ONLINE,OFFLINE,OFFLINE_GROUP,OFFLINE_BULK}_CONCURRENCY` for the worker's per-subject consumers
- `FLARE_CORE_SIGNALING_ONLINE_PUSH_PROXY_URL` for Online's device handoffs and push binding revocations
- `FLARE_CORE_MQ_DEFAULT_BACKEND`

Do not add active TOML keys that are not consumed by `FlareAppConfig` or a service-owned typed settings loader. A non-working knob is worse than no knob.

## Rules

- Commit concise defaults and examples, not secrets.
- Use `overrides/*.toml` for deployment overlays that need the full recursive merge surface.
- Use `environments/{FLARE_CORE_ENV}.toml` only for `[mq]` and `[object_storage.*]` until the loader is widened.
- `environments/production.example.toml` and `environments/staging.example.toml` are examples and are never loaded: `FLARE_CORE_ENV=production` or `FLARE_CORE_ENV=staging` keeps the object store from `base.toml` and `FLARE_CORE_S3_*`. Copy one to `production.toml` / `staging.toml` in the deployment to activate an overlay. Only `*.example.toml` files are committed here.
- Keep service config files one service per file, kebab-case file names, snake_case table names.
