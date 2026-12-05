# Five-minute start

**English** · [中文](./QUICKSTART.zh-CN.md)

Goal: **without writing a line of code and without an identity system**, get the
open-source stack running and call a real API with a real token.

## What you get

The open-source part is **communication infrastructure**. It does not include an account
system — no signup/login, no friends, no group governance, no moments. So this guide will
not have you "register an account and log in"; that path lives in the commercial layer.

The development stack can exchange an application credential for Alice’s Core access token. The gateways validate it using public keys published by Capability.

## 1. Start dependencies

```bash
docker compose -f deploy/docker-compose.yml -f deploy/docker-compose.nats.yml up -d \
  consul redis postgres nats rustfs
```

Only these five are required. Kafka is in `docker-compose.kafka.yml`, while Grafana,
Loki, Prometheus and Tempo are in `docker-compose.observability.yml` — useful once
you run this for real, but pulling them just to evaluate the core costs you several
minutes and a few GB for nothing.

## 2. Initialize and start Core

Initialize a dedicated database using the [initial schema guide](../initial/README.md).
Set `FLARE_CORE_POSTGRES_URL` to the runtime role’s connection string before starting Core.
Use the [application provisioning guide](./MANAGEMENT-INTEGRATION.md#4-provision-an-application-through-capability)
to register a control issuer and project the active development application `0` through Capability.

```bash
./scripts/start_server_core.sh
./scripts/check_services.sh
```

## 3. Exchange an application token

The development launcher generates an exchange credential for application `0`.
Send it to the local gateway through standard input.

```bash
TOKEN=$(
  jq -n --rawfile secret logs/.dev-application-tokens/exchange \
    '{app_id: "0", user_id: "alice", app_secret: ($secret | rtrimstr("\n"))}' |
    curl -fsS -H "Content-Type: application/json" --data-binary @- \
      http://127.0.0.1:50050/api/v1/auth/tokens |
    jq -er '.data.token'
)
```

## 4. Call an API

```bash
printf "Authorization: Bearer %s\n" "$TOKEN" |
  curl -fsS --header @- http://127.0.0.1:50050/api/v1/conversations
```

Getting this far means transport, token validation and the service chain all work.

## 5. Prove it in one command (do this first)

```bash
./scripts/smoke_opensource.sh
```

It runs five real end-to-end cases (send + persist, event bus, full event surface,
full operation surface, unread regression) plus the E2EE demo, **without touching any
commercial component**. Exit code 0 means all passed:

```
✓ Open-source stack is self-sufficient: 6/6 passed (no commercial components involved)
```

> RTC room join is deliberately not one of the six: it comes from the SFU capability
> plugin, which does not live in the open-source repos. When that plugin is not running
> the example skips the step with a note instead of failing — otherwise anyone who cloned
> only the public repos would think the core path is broken.

The examples obtain application tokens using the credential created by the local launcher.

`capability_link_preview.rs` is a capability plugin. Core only routes plugin calls a
control plane has authorized (a platform-signed, leased projection), so on the open-source
stack it runs together with `capability_dev_control.rs`, which plays that control plane
locally. `scripts/smoke_plugin_lifecycle.sh` runs the whole sequence (see `scripts/README.md`).

---

## From demo to production

Your backend validates its user session and exchanges it for a Core application token.
Keep exchange credentials and signing private keys on the server. See the
[application token contract](./AUTH-TOKEN-ISSUANCE.md).

### Plug in your business rules

`crates/flare-im-core-hooks` runs the `message.pre_send` hook: allow, reject or rewrite a message
before it is stored. Content moderation and send permissions belong at this layer. See the
[hook contract](HOOK-PLUGIN-CONTRACT.md).

---

## Stuck?

| Symptom | Cause |
|---|---|
| API returns 401 | Check the application, issuer, token purpose and expiry |
| Connection reports "negotiation timeout" | Almost always **token validation failure**, not a network problem — check the gateway log for `Token validation failed` |
| A service won't start | `./scripts/check_services.sh` points at whichever dependency isn't ready |

---

Once it runs, see [INTEGRATION.md](./INTEGRATION.md) to wire it into your own product:
how to connect your identity system, how to use each platform client, the three things to
change for production, and which parts you need to implement yourself.
