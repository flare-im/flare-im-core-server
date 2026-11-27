# Core initial communication schema

Generic messages, events, conversations, media ACLs, transport credentials, Hook
execution and durable evidence live here. IM Server directories and product policy
remain outside Core. No tenant zero or wildcard RTC grant is created.

The cluster administrator installs the reviewed TimescaleDB extension in the
new database and assigns database ownership to the isolated `core_initialize`
login from `roles.sql`. `database.sql` makes the installation boundary explicit:
only the owner and `core_runtime` can connect, and PUBLIC has no CONNECT or
TEMPORARY privilege. This matches the canonical lab launcher
`ensure_database("core", "core_initialize", ["core_runtime"])`. Services use `core_runtime`, which has no DDL/owner
ability. The initializer currently reviews PostgreSQL 16 with TimescaleDB
2.29.1 or 2.30.0; other environments fail closed until source profiles are
reviewed. Neither initializer command uses or creates a SQLx migration ledger.

Set `FLARE_CORE_INITIAL_DATABASE_URL` privately and set `FLARE_CORE_INITIAL_DATABASE` to the
same explicit database name. Passwords and connection URLs must stay out of
logs. Then run the normal `flare-core-initialize` binary with no argument for a
fresh, empty database. Schema, system seeds and the `core_initial_schema`
marker (version 1, the SHA-256 of schema plus NUL plus seeds) commit in one transaction.
Replay verifies the full current source shape and authority without
resetting configuration or data. Unrelated nonempty databases are rejected.

## One initial model, no upgrades

Before the first release there is exactly one model: `schema.sql` and `seeds.sql`.
A structural change edits them directly; databases created from an older source
are rebuilt, never upgraded (the initializer refuses them because the marker or
the catalog differs). There is no upgrade command, archived version or forward
DDL.

`descriptors/pg16-ts<version>.json` holds the accepted catalog shape for each
reviewed TimescaleDB version: relations, columns, indexes, constraints,
triggers, functions, schema/role/database ownership and ACLs, and Timescale
settings, as `catalog.sql` reads them, plus the SHA-256 of `schema.sql`,
`seeds.sql`, `roles.sql`, `database.sql` and `catalog.sql`. Every change to
those sources regenerates both descriptors on a disposable PostgreSQL 16
container with each reviewed TimescaleDB version (fresh initialization, then
`catalog.sql`); a hand-edited descriptor is never accepted.

The installation-specific superuser that installs Timescale and owns its
actual extension-member namespaces is normalized as a typed bootstrap principal;
its superuser status, namespace membership and every ACL permission remain
checked. Application owners and ACL grantees are exact.

Fresh initialization preserves the system capability configuration after
completion. SQL fixtures validate schema, transactions and ACLs; they do not
prove API message/ACK or delivery behavior.
