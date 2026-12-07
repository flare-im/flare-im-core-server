# Flare IM Core Configuration

This directory is the one typed configuration tree every Core service binary loads
(design: `flare-im-engineering/designs/server-configuration.md` in the workspace). The services still run as
separate processes; each one reads the whole tree, checks it, and deserializes its own section.

## Shape

The tree has six top-level sections; any other top-level key is a startup error.

| Section | Holds |
| --- | --- |
| `deployment` | `tier` (`development` / `staging` / `production`), `region`, `instance_id` (defaults to `HOSTNAME`). The environment name comes from `--env` / `FLARE_CORE_ENV`, never from a file. |
| `observability` | `logging` (`level`, `format = "text" \| "json"`), `metrics`, `tracing` (`OTEL_*` defaults). |
| `registry` | `mode = "consul" \| "etcd" \| "static"`, `endpoints`, `namespace`, `ttl_secs`, `load_balance`, and the static address book `[registry.static.core]` (keys are service section keys). The production tier rejects `static`. |
| `resources` | Named connections services refer to: `postgres.*`, `redis.*`, `nats.*`, `kafka.*`, `object_storage.*`. One Redis resource per database (the DB number is in its URL). |
| `product` | Settings shared by all Core services: `product.metrics`, `product.mq` (`default_backend`, JetStream and Kafka profiles). |
| `services` | One private section per service, `[services.<key>]`. Keys are checked against the service catalog. |

## Files and layer order

```text
config/
├── base.toml                 runtime sections, resources, product
├── services/<crate>.toml     one [services.<key>] per file
├── environments/<env>.toml   only what differs per environment (development, staging, production)
├── overrides/*.toml          per-machine overrides, git-ignored
└── hooks*.toml               static hook registry files (data, not config; see below)
```

Layers, lowest to highest: code defaults (and the catalog's default listen port) → `base.toml` →
`services/*.toml` → `environments/<env>.toml` → `overrides/*.toml` → `FLARE_CORE__<PATH>` variables →
`--set <path>=<value>`. Tables merge deeply; arrays are replaced as a whole.

- Location: `--config <dir|file>` (repeatable) or `FLARE_CORE_CONFIG` (`:`-separated). A given path
  that does not exist is a startup error. Without either, only code defaults and variables apply.
- Environment: `--env <name>` or `FLARE_CORE_ENV`, default `development`. A non-development name
  without its `environments/<name>.toml` is a startup error.

## Overrides

A non-secret value is overridden with `FLARE_CORE__` plus the path, `__` between segments, the value
parsed as a TOML literal:

```text
FLARE_CORE__REGISTRY__MODE=static
FLARE_CORE__REGISTRY__STATIC__CORE__PUSH_PROXY=http://push-proxy:50091
FLARE_CORE__SERVICES__PUSH_WORKER__OFFLINE_DELIVERY_BACKEND=disabled
FLARE_CORE__SERVICES__CONVERSATION__TRUSTED_INTEGRATION_PRINCIPALS=["flare-im-bridge"]
FLARE_CORE__RESOURCES__POSTGRES__CONVERSATION__MAX_CONNECTIONS=64
```

Overrides are type-checked like files: a misspelled service, field or wrong type stops the process.
An empty value is the empty string, not "unset" (an empty URL or path is invalid). A single-underscore
`FLARE_CORE_<X>` variable is read only when it is `FLARE_CORE_CONFIG`, `FLARE_CORE_ENV` or a secret
referenced below; any other has no effect.

## Secrets

Secret fields hold only references, never values, in files, overrides and `--set`:

```toml
[resources.postgres.conversation]
url = "env:FLARE_CORE_POSTGRES_URL"         # read the variable
[services.api_gateway]
token_secret = "file:/run/secrets/core-api"  # read the file (absolute path, at most 64 KiB)
```

Connection strings with passwords (Postgres, Redis, NATS) are secrets. Many secret fields default to
a reference (for example `services.api_gateway.application_tokens.signing_key` defaults to
`env:FLARE_CORE_TOKEN_SUBSCRIBER_SIGNING_KEY`); optional ones are off until a file or override writes the
reference, and a written reference whose variable is unset or empty is a startup error. A service
resolves only the secrets of its own section and the resources it refers to.

On a development machine `scripts/start_server.sh` writes every value the local stack needs to the
git-ignored `logs/dev.env` (mode 0600).

## Checking

Every binary takes two switches, handled before anything binds:

```bash
set -a; . logs/dev.env; set +a
FLARE_CORE__REGISTRY__MODE=static target/debug/flare-conversation --config config --check-config
target/debug/flare-conversation --config config --env production --print-config
```

- `--check-config` runs the shape, type, reference and semantic checks and exits (0 = valid).
- `--print-config` prints the effective tree with the source of each value; secrets print as their
  reference.

## Service index

| File | Section | Binary |
| --- | --- | --- |
| `flare-admin-gateway.toml` | `[services.admin_gateway]` | `flare-admin-gateway` |
| `flare-api-gateway.toml` | `[services.api_gateway]` | `flare-api-gateway` |
| `flare-capability.toml` | `[services.capability]` | `flare-capability` |
| `flare-conversation.toml` | `[services.conversation]` | `flare-conversation` |
| `flare-media.toml` | `[services.media]` | `flare-media` |
| `flare-message-ingest.toml` | `[services.message_ingest]` | `flare-message-ingest` |
| `flare-orchestrator.toml` | `[services.orchestrator]` | `flare-orchestrator` |
| `flare-push-proxy.toml` | `[services.push_proxy]` | `flare-push-proxy` |
| `flare-push-server.toml` | `[services.push_server]` | `flare-push-server` |
| `flare-push-worker.toml` | `[services.push_worker]` | `flare-push-worker` |
| `flare-signaling-gateway.toml` | `[services.signaling_gateway]` | `flare-signaling-gateway` |
| `flare-signaling-online.toml` | `[services.signaling_online]` | `flare-signaling-online` |
| `flare-signaling-route.toml` | `[services.signaling_route]` | `flare-signaling-route` |
| `flare-storage-reader.toml` | `[services.storage_reader]` | `flare-storage-reader` |
| `flare-storage-writer.toml` | `[services.storage_writer]` | `flare-storage-writer` |
| `flare-sync-orchestrator.toml` | `[services.sync_orchestrator]` | `flare-sync-orchestrator` |

Discovery names are the binary names; they cannot be renamed per deployment (separate deployments
with `registry.namespace`).

## Rules

- Commit defaults and examples, never secret values. `environments/production.toml` and
  `staging.toml` are real, loadable files and are checked by each service's `tests/config_examples.rs`.
- Put per-machine settings in `overrides/*.toml` (git-ignored), not in committed files.
- Do not add a key nothing reads: every section denies unknown fields, so a dead key is an error.
- `hooks*.toml` are static hook registry data that Message Ingest reads from
  `services.message_ingest.hook_config` (`hooks.toml` links to the active profile, see
  `scripts/lib/hooks_profile.sh`).


## Control-plane workload issuers

Capability and Online use a separate trust registry for workload tickets. Each
grant identifies the authenticated subject, audience and exact operation. Use
`apps = ["*"]` to cover named applications and `deployment_scope = true`
when a grant may cover the entire deployment. Unregistered subjects, audiences
and operations are rejected.

```toml
[[services.capability.control_issuers]]
issuer = "local-control"
public_key = "file:/etc/flare/local-control.pub"

[[services.capability.control_issuers.grants]]
subject = "app-provisioner"
audience = "flare-core-projection"
operations = ["/flare.control.v1.AppProjectionService/UpsertApp"]
apps = ["0"]
```

Use `services.signaling_online.control_issuers` to grant
`/flare.signaling.online.v1.OnlineService/KickApp` to a scheduler. That grant
uses the projection audience and a named application scope. Client build counts
use the separate read-only `flare-core-build-stats` audience. Package staging
and registration use their exact `flare.capability.v1.PluginPackageAdminService`
RPC names with a deployment-wide grant.
