# Flare Storage Service

English · [中文](README.zh-CN.md)

> **Status**: The core path uses PostgreSQL / TimescaleDB as the sole persistent database; Redis only carries the hot cache, WAL, short-lived state.

`flare-storage` contains two core services:

- `flare-storage/writer`: consumes MQ storage events and completes message archiving, the event stream, the ledger, the hot cache, and ACKs.
- `flare-storage/reader`: provides queries for historical messages, the event stream, audit, and export.

## Design boundaries

- Does not use MongoDB to store message bodies or real-time data.
- Does not perform cross-database synchronous dual-writing of the same message data.
- PostgreSQL / TimescaleDB is the sole persistent database family for messages, events, the ledger, and audit queries.
- Redis is only used for the hot cache, the send/write WAL, presence/short-lived state, and read-path acceleration.
- MQ is the asynchronous boundary of the write path; when the writer fails to consume, it goes into retry / DLQ, rather than making the access layer synchronously wait for database success.

## Writer

Responsibilities of `flare-storage/writer`:

- Consume storage topics such as `flare.im.message.storage` and `flare.im.message.events`.
- Use PostgreSQL `message_idempotency_ledger` and `message_write_ledger` for duplicate delivery; retry the durable event stream before ACK. Redis reservations never prove completion.
- Write messages into `messages`, and write operation/sync events into `events`.
- Maintain the hot cache and write-stage state.
- Publish ACK or failure status, for client ack/sync convergence and operational troubleshooting.

Durable message write flow:

```text
flare-message-ingest
  -> MQ main
  -> flare-orchestrator fanout
  -> storage topic
  -> flare-storage/writer
  -> PostgreSQL / TimescaleDB
  -> ACK / retry / DLQ
```

Failure handling:

- Retryable errors go into `message_retry_topic`.
- Errors that exceed the retry budget or are unrecoverable go into `message_dlq_topic`.
- A redelivered event is checked against the existing `events` row at the same `(app_id, conversation_id, seq)`: the same event (identical, re-encoded with a different map entry order, stored with the type number of the pre-fix writer, or the same message differing only in metadata) is accepted as a duplicate and the existing row is kept; a different event is a conflict and goes through retry to the DLQ.
- `message_write_ledger` records stages such as archive/event/ack, to facilitate troubleshooting by `app_id + server_id`.

## Reader

Responsibilities of `flare-storage/reader`:

- `QueryMessages`: query messages by conversation, seq, time range, and pagination cursor.
- `GetMessage`: query details by message ID.
- `QueryMessageEvents`: query the event stream related to a message.
- `QueryMessageWriteLedger`: query the write stage and failure reason.
- `ExportMessages`: register an export task; the file generation is performed by a subsequent worker.
- Message-operation queries and audit reads uniformly go back to the source PostgreSQL / TimescaleDB, with Redis serving only as a cache.

## Configuration

Writer settings (`[services.storage_writer]`): `jetstream` / `kafka` (MQ profile names in `product.mq`),
`consumer_group`, `ack_subject`, `message_retry_topic`, `message_dlq_topic`, `message_retry_delay_ms`,
`postgres` (resource `storage_writer`; pool size in `resources.postgres.storage_writer`), `wal_store`
(resource `message_wal`), `wal_hash_key`, `redis_hot_ttl_seconds`, `redis_hot_tail_limit`, `audit` / `usage`
(NATS resources), `write_proof_public_key` (default `env:FLARE_CORE_WRITE_PROOF_PUBLIC_KEY`).

Reader settings (`[services.storage_reader]`): `postgres` (resource `storage_reader`), optional `redis`,
`redis_message_cache_ttl_seconds`, `redis_session_cache_ttl_seconds`, `audit`, `roster_policy_url`,
`trusted_integration_principals`, `internal_ctx_public_key(s)`.

Both processes share one Redis connection per process, bounded by (fields of each section):

- `redis_connect_timeout_ms`: each connection attempt, TCP plus handshake (default 2000). After a failed connect the process does not try again for this long and fails fast instead.
- `redis_response_timeout_ms`: each command or pipeline (default 3000).
- `redis_connect_retries`: retries after a failed connection attempt, 0 to 5 (default 1, about 1 to 2 s apart).

With the defaults an unreachable Redis fails a call within about 6 s. The Writer only logs a failed hot-cache write (WARN, `storage_writer_persist_total{path="hot_cache",result="error"}`) and still acknowledges the durable write; the Reader falls back to PostgreSQL. A value outside its range stops the process at startup.

The configuration is the typed tree under `config/` (`[services.storage_writer]` / `[services.storage_reader]`, resources in `base.toml`; see `config/README.md`); deployments override single values with `FLARE_CORE__SERVICES__STORAGE_WRITER__<FIELD>` / `FLARE_CORE__SERVICES__STORAGE_READER__<FIELD>` and inject secrets (`FLARE_CORE_POSTGRES_URL`, `FLARE_CORE_MESSAGE_WAL_REDIS_URL`, `FLARE_CORE_WRITE_PROOF_PUBLIC_KEY`, ...) by the `env:` references.

## PostgreSQL / TimescaleDB

The authoritative schema is the single initial model `initial/schema.sql`, created by `flare-core-initialize` (see `initial/README.md`). A database with an older structure is rebuilt (`make dev-reset` for development), never upgraded. The DDL is not duplicated in this README, to avoid schema drift.

Current core conventions:

- `messages` is the message aggregate root, built as a TimescaleDB hypertable by `created_at`.
- `timestamp` is the business message time, used for the timeline, filtering, and display; it is not used as the partition key.
- `events` is a durable event stream, with event idempotency guaranteed by `app_id + conversation_id + seq`.
- `message_write_ledger` is a regular table, responsible for the final idempotency of `app_id + server_id` and diagnosing write-path status.
- Sync queries preferentially use `(app_id, conversation_id, seq)`.
- Management-side retrieval preferentially uses a composite index of app + dimension + `timestamp DESC`.

For the complete fields, indexes, compression policies, and triggers, see `initial/schema.sql` and `deploy/TIMESCALEDB_GUIDE.md`.

## Verification

```bash
cargo test --package flare-storage-writer
cargo test --package flare-storage-reader
```
