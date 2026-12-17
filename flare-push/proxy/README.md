# Flare Push Proxy

English · [中文](README.zh-CN.md)

Exposes the **PushService** gRPC API (`push_service.proto`), writing the push requests submitted by callers into MQ, which the [Push Server](../server) consumes to perform online/offline routing and the actual push.

Code layout: the crate follows the shared server skeleton (`domain/`, `application/`, `infrastructure/adapters/`, `interface/grpc/`, `bootstrap/`). It only validates and forwards push tasks; `domain/` holds just the queued request and its ports.

## Responsibilities

- **PushMessage**: receives a `PushMessageRequest`, wraps its `Message` in a protobuf `MqEnvelope` (`payload_kind = MESSAGE`, `push_only = true`, keyed by conversation ID), and writes it to the message-push inbound topic (default `flare.im.push.messages`). This is the same wire format as the message pipeline's push-only records and is decoded by the Push Server's message consumer; `MqEnvelope` has no push-options field, so the request's `options` / `metadata` are not carried in the MQ record.
- **PushNotification**: receives a `PushNotificationRequest`, constructs a bare `PushEnvelope`, and writes it to the unified envelope topic (default `flare.im.push.envelope`).
- **PushCustom**: receives a `PushCustomRequest`, constructs a bare `PushEnvelope`, and writes it to the unified envelope topic (default `flare.im.push.envelope`).
- **ReportDeviceHandoff**: receives a `DeviceHandoff` (a device whose new-message alerts move from its live link to the push channel) and writes it as-is to `flare.im.push.handoff`, keyed by user ID. It is not on any user path: only the verified service identities of the signaling gateway and the signaling online service are admitted, the handoff's app must be the caller's signed app, and a handoff carries at most 128 pending items.
- **RevokeDeviceBindings**: server-initiated revocation of device push bindings, called by the signaling online service when a device, a user or the app is kicked, a device is replaced by another device, or identity sessions are revoked. It writes nothing to MQ; it removes the bindings from the device token registry. Only the verified `flare-signaling-online` service identity is admitted, the request app must be the caller's signed app, `registered_before` (Unix ms) is mandatory, and `reason` is one of `kicked`, `identity_revoked`, `app_kicked`, `device_replaced`. The request names one scope: a device of a user, every device of a user, the whole app, or 1 to 100 identity session UUIDs of a user; parked devices without an online session are covered. Each binding records the identity session it was registered under, taken from the verified user context. Only bindings registered at or before `registered_before` are revoked, except that a binding of a revoked identity session goes whenever it was registered, across all providers, and each is left in the same state as a client revocation (`RevokeDevicePushBinding`): the slot keeps its version, the binding ID is a 24-hour tombstone. The response carries the number of bindings revoked; zero is success and repeats are safe.
- **ReportPushReceipts**: arrival receipts a device reports after a push reached it (the iOS notification extension, or the app process), at most 100 per call. Only the user identity the API gateway signs is admitted; app and user must be the signed ones. Each receipt whose provider (`apns`, `fcm`, `getui`) and path (`extension`, `app`) are known is written as a `receipt` entry of the push decision trace and counted in `flare_push_receipts_total{vendor, app_version, path}` (app versions outside 32 characters of `[0-9A-Za-z._+-]` count as `other`); malformed receipts are skipped. Receipts never affect delivery.
- **PushUserService.RegisterDeviceToken / InspectDeviceBinding**: a user registers or inspects a push binding; the response carries `deliverable`: the signed app lists the requested provider in `services.push_proxy.mobile_push_status_file` (the console's `flare.mobile-push-status/v1`, no secrets, read on every request). Not configured, unreadable, the wrong schema or expired all answer `false`. The internal `PushService` RPCs of the same name leave the field unset.
- **PushAdminService.AdminQueryPushTrace**: a user's push decision trace (24 hours in the push Redis, written by Push Server, Push Worker and this service), for one message or the newest `limit` (default 20, at most 50). Only the Staff context Admin Gateway forwards is admitted, verified like Online's `AdminListUserDevices` (`core:users:read`, app from the context). The trace writer is configured in `[services.push_proxy.trace]`.
- **PushAdminService.AdminQueryPushHealth** (`core:push:read`): the app's delivery health per vendor (`apns`, `fcm`, `getui`, `jpush`): successes, failures and dead tokens over the current hour and the last 24 hours, and the latest failure's vendor code. Push Worker counts them hourly in the push Redis next to its `vendor` trace entries; see `flare_im_core_contracts::push_health`.
- **PushAdminService.AdminSendTestPush** (`core:push:write`, audit reason and idempotency key required): a fixed-text test notification to every binding of one user of the app (or one named device). At most 6 per app per minute (`RESOURCE_EXHAUSTED`, reason `PUSH_TEST_RATE_LIMITED`); a user without a binding in the app is `NOT_FOUND` (`PUSH_TEST_NO_BINDING`). Push Server plans one task per binding regardless of presence and outside the notify gate; Push Worker sends it with fixed copy in the binding's language and leaves it out of usage. The answer lists each device's vendor result read from the decision trace within 8 s; `pending` says some device had none yet. Neither route returns tokens or secrets; both are written to `admin_audit`.
- RPCs such as template push, scheduled push, and status query currently return `Unimplemented` and can be extended as needed.

## Configuration

| Environment variable | Description | Default |
|----------|------|------|
| `FLARE_CORE_PUSH_PROXY_LISTEN` | gRPC listen address | `0.0.0.0:50091` |
| `FLARE_CORE_PUSH_PROXY_JETSTREAM_URL` | JetStream address | Same as the push config or `nats://127.0.0.1:24222` |
| `FLARE_CORE_PUSH_PROXY_PUSH_REQUEST_TOPIC` | Message-push inbound topic | `flare.im.push.messages` |
| `FLARE_CORE_PUSH_PROXY_PUSH_ENVELOPE_TOPIC` | Notification/custom unified envelope topic | `flare.im.push.envelope` |
| `FLARE_CORE_PUSH_PROXY_PUSH_ONLINE_TOPIC` | Online push task topic | `flare.im.push.online` |
| `FLARE_CORE_PUSH_PROXY_PUSH_OFFLINE_TOPIC` | Offline push task topic | `flare.im.push.offline` |
| `FLARE_CORE_PUSH_PROXY_JETSTREAM_TIMEOUT_MS` | JetStream send timeout (milliseconds) | `5000` |

It can also be indirectly influenced at bootstrap via the JetStream config reference (`push_server.jetstream`) in application configs such as `config/services/flare-push-server.toml`.

## Running

```bash
# Use the default configuration
cargo run -p flare-push-proxy

# Specify the listen port and JetStream
FLARE_CORE_PUSH_PROXY_LISTEN=0.0.0.0:50091 \
FLARE_CORE_PUSH_PROXY_JETSTREAM_URL=nats://127.0.0.1:24222 \
cargo run -p flare-push-proxy
```

## Relationship with the Push Server

- **Proxy**: a stateless gRPC entry point, responsible only for authentication (optional), parameter validation, and writing to MQ.
- **Server**: consumes `flare.im.push.messages`, `flare.im.push.events`, `flare.im.push.envelope`, and `flare.im.push.handoff`, checks per-device reachability, generates `PushTaskEnvelope`s (one online task per recipient batch, one offline task per bound device that is not live), and then writes them to the online/offline worker topics. A handoff produces catch-up offline tasks for the handed-off device only.

`FLARE_CORE_PUSH_PROXY_PUSH_ENVELOPE_TOPIC` must match the Push Server's `push_envelope_topic`, otherwise notifications and custom pushes will not be received by the unified-envelope consumer.
