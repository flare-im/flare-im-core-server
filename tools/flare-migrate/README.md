# Core migration ledger

`flare-migrate` is a Python 3 + `psql` tool with no additional Python/Rust dependency. The authoritative production history is `migrations/*.sql`. It maintains `public.flare_schema_migrations(version BIGINT PRIMARY KEY, checksum TEXT, applied_at TIMESTAMPTZ, baseline_admission JSONB, admission_sha256 TEXT)`; checksum is SHA-256 of the exact immutable file bytes. The last two columns are paired and non-null only on version 0001 when a reviewed existing database is adopted. Fresh execution of 0001 leaves both null.

## Commands

Set `DATABASE_URL` securely in the environment, or set explicit libpq `PGHOST`, `PGPORT`, `PGUSER`, `PGDATABASE` and optionally `PGPASSFILE`. No implicit database/container default is selected. Credentials are not passed in argv or emitted in diagnostics. `PSQL` may select a psql executable path, not a shell command.

`DATABASE_URL` accepts an explicit `postgres://` / `postgresql://` host/database URI;
it is decoded into discrete libpq environment settings, never assigned as a literal
`PGDATABASE` name. It overrides inherited PG connection settings. URL options are
limited to `sslmode`, `sslrootcert`, `sslcert`, `sslkey` and `connect_timeout`, without
duplicates; use explicit PG settings for separately reviewed Unix-socket/passfile setups.

```sh
bash scripts/migrate_db.sh            # run
bash scripts/migrate_db.sh status     # read-only applied/pending count
bash scripts/check_schema_parity.sh   # read-only checksums + latest logical schema
python3 tools/flare-migrate/flare_migrate.py snapshot  # catalog only; no application rows
python3 tools/flare-migrate/flare_migrate.py admission-evidence  # read-only, UNAPPROVED seed review input
bash scripts/migrate_db.sh run --baseline-admission /secure/operator-reviewed-admission.json
```

Run in a maintenance window with writers stopped and a verified backup. The entire pending batch, including ledger entries, commits in one PostgreSQL transaction. A transaction-scoped advisory lock rejects a second migrator. DDL lock timeout is 5 seconds; each statement timeout is 10 minutes. Failure rolls back the complete batch; a failing or inaccessible database is never a successful SKIP. Never edit an applied file to resolve drift: recover the authentic migration source or investigate the database history.

Ordinary `CREATE INDEX` replaces the old standalone patch's `CONCURRENTLY` so index creation and its ledger commit are atomic. This is deliberately a maintenance-window path, not an online/index-backfill orchestration product. The tool rejects client meta-commands, explicit transaction control and concurrent DDL inside migration files, including transaction keywords hidden behind nested comments or comments between `PREPARE` and `TRANSACTION`.

## Frozen history and patch mapping

| Ledger | Source / purpose |
|---|---|
| 0001 | Frozen `deploy/init.sql` shape at the pre-SEC05 snapshot: all DROP statements removed; `media_assets.owner_id` reserved for 0008 |
| 0002 | `20260701_add_messages_thread_id.sql` |
| 0003 | `20260810_add_participant_visible_from_seq.sql` |
| 0004 | `20260812_add_participant_mention_only.sql` |
| 0005 | `20260831_fix_message_status_enum_drift.sql`, with mandatory provenance gate |
| 0006 | `20260901_participants_joined_at_index.sql`, transactional index creation |
| 0007 | `20260924_add_tenant_projection_version.sql` |
| 0008 | `20260929_media_authenticated_owner.sql`, transaction controlled by ledger |
| 0009 | `20261003_operation_history_event_identity.sql`: `message_operation_history.conversation_id`/`seq` and a partial unique index on (tenant, conversation, seq, message); rows written before it keep NULL identity, existing duplicates are kept. The index build holds a SHARE lock and scans the whole table until the batch commits, blocking writes to it; for a large table pre-build the columns and the index `CONCURRENTLY` first (`docs/06-testing-performance-and-operations.md`), after which 0009 finds both and only records its unchanged checksum |
| 0010 | `20261004_credential_projection.sql`: hash-only credential keys and permanent empty-snapshot watermarks; no lifecycle authority or default credentials, no tenant auto-provisioning |
| 0011 | `20261009_plugin_endpoints.sql`: `capability_plugin_endpoints`, the plugin registrations every Capability instance shares (`RegisterPluginEndpoint` writes through, each instance re-reads it and removes rows that neither re-registered nor passed a health check within the TTL); CHECKs mirror what the RPC refuses (wildcard or empty tenant, empty plugin or authority, labels that are not an object, `unverified` inconsistent with `declared_operations`). Endpoints from configuration are never stored. Additive only: no existing row or object changes |
| 0027 | `20261107_drop_legacy_plugin_channels.sql`: drops `capability_plugin_endpoints` and `capability_user_grants`; the seed check treats the RTC grant as gone from here on |
| 0029 | `20261109_application_media_ownership.sql`: adds typed User/Application ownership and General/Avatar/Image purpose to `media_assets`; historical rows remain User/General and Application ownership requires `owner_id = tenant_id` |
| 0030 | `20261111_user_notification_settings.sql`: adds `user_notification_settings` (per tenant and user: quiet hours, preview, multi-device policy, settings version; six named CHECK constraints) and `conversation_participants.notify_all` with a partial index over the participants that turned it on; no data is rewritten |
| 0031 | `20261113_plugin_web_bundles.sql`: version-level review state of plugin web bundles (digest, size, approval and final withdrawal); per-application addresses and bridge permissions come with the authorization projection |
| 0032 | `20261118_conversation_send_idempotency.sql`: include conversation in the send receipt key; preserve existing receipts and recover the earliest persisted result of reused sends within the seven-day retention window |
| 0020 | `message_idempotency_ledger`: the first result of every client send, keyed by (tenant, sender, `client_msg_id`) and hash-partitioned into 32 partitions on (tenant, sender) so the key stays unique across time; Storage Writer claims a row in the transaction that writes the message, ingest reads it back for resends older than the Redis dedup window, and a Writer task deletes rows older than seven days in batches. Additive only |

The initial snapshot already contains several historical additive DDL changes. Their archived patches remain explicit numbered steps; `IF NOT EXISTS` makes those specific changes no-ops after the frozen snapshot. They are recorded through execution, not assumed applied because a table exists. Historical `deploy/patches` are retained for traceability, not an alternative automatic upgrade path.

The baseline inherits the existing development tenant `0` and RTC bootstrap grant. This task does not reinterpret those seed policies; production provisioning/security configuration must review or remove development grants before admitting users.

## Existing-database admission is strict

An unledgered, nonempty Core public schema is eligible only if it exactly matches one of the reviewed `schema/baseline*.json`, `schema/v0008*.json`, `schema/v0009*.json`, `schema/v0010*.json`, `schema/v0011*.json`, `schema/v0019*.json` or `schema/latest*.json` profiles. Only baseline version 0001 is registered without replay; all remaining migration steps execute and are recorded normally. A matching `v0008` profile handles a manually applied SEC05 patch without rewriting legacy ownership.

The reviewed shapes (`REVIEWED_SHAPES`) are `baseline` (after 0001; 0002–0007 change nothing on it), `v0008`, `v0009`, `v0010`, `v0011`, `v0019`, `v0020`, `v0022`, `v0023`, `v0027`, `v0028`, `v0029`, `v0030`, `v0031` and `latest` (after 0032). `run` checks the current shape against this set before executing anything; databases ledgered at any of those versions can upgrade to the latest, while other shapes are refused. When a new migration changes the shape: copy every `latest*.json` to `v<NNNN>*.json` for the previous last version, add that name to `REVIEWED_SHAPES`, then regenerate `latest*.json` with the `snapshot` command on a fresh database migrated in a real instance of each reviewed environment. Before regenerating, check that the same procedure reproduces the committed `latest*.json` byte for byte; the profile diff must contain only the objects the migration adds or changes.

The 0031 profiles are preserved as `v0031*.json`. On 2026-11-18 an owned, network-isolated PostgreSQL 16 TimescaleDB container first reproduced both existing profiles byte for byte with extensions pinned to 2.29.1 and 2.30.0. Applying 0032 changes only the idempotency ledger primary keys and their indexes; Timescale configuration is unchanged. Both 0031-to-0032 upgrades and fresh 32-step databases pass `run` and `verify`. The migration takes an exclusive DDL lock and backfills up to seven days of sends: use the maintenance window and backup procedure above, and upgrade Writer/Ingest together. Historical migration bytes remain frozen.

The 0030 profiles are preserved as `v0030*.json`; they are the profiles generated for 0030 above. The 0031 profiles were generated on a disposable PostgreSQL 16.15 container with TimescaleDB 2.29.1 and 2.30.0 from the 0029 shape, before 0030 existed, and add only the `plugin_web_bundles` table: one relation, eight columns, six constraints (primary key, foreign key to `plugin_versions` and four CHECKs) and the primary key index; no previous definitions or Timescale configuration change. The current `latest*.json` are the 0030 profiles plus these definitions, joined from the two generated sets when the two migrations met; neither set was regenerated after that.

The 0029 profiles are preserved as `v0029*.json`. On 2026-11-12 a temporary PostgreSQL 16.15 container from the cached TimescaleDB image, each database created from `template0` and pinned to 2.29.1 or 2.30.0, first reproduced both previous `latest*.json` byte for byte; the new profiles add exactly the 21 definitions of migration 0030 (1 relation, 11 columns, 7 constraints, 2 indexes) with no removal and no Timescale configuration change. Databases at 0029 upgrade with one executed step and then pass `verify`.

The 0028 profiles are preserved as `v0028*.json`. An independent owned PostgreSQL 16.15 cluster with the actual cached TimescaleDB 2.29.1 and 2.30.0 libraries reproduced both old profiles byte for byte before applying 0029. The new profiles add only two columns and three CHECK constraints on `media_assets`; no previous definitions, Timescale configuration or seed state changes. This is schema/migration evidence, not production backup/restore or object-store acceptance.

0010 profiles were generated in an isolated, networkless cached PG16 TimescaleDB container for both 2.29.1 and 2.30.0. The original 0009 profiles were reproduced byte for byte and preserved as `v0009*.json`; each delta contains exactly 18 objects belonging to the two new credential tables, with no changes to earlier objects, Timescale configuration or seeds. This is migration/component evidence, not SaaS full-stack acceptance. An older migrator will reject a 10-row ledger; build a schema-aware rollback candidate before advancing an installation. Do not downgrade the ledger or restore an entire live database to force rollback.

The version 0011 profiles are preserved as `v0011*.json`. Their delta from version 0010 is the 25 definitions for `capability_plugin_endpoints`.

The version 0019 profiles are preserved as `v0019*.json`. They were captured by replaying 19 migrations on isolated PostgreSQL 16 databases with TimescaleDB 2.29.1 and 2.30.0; they preserve the 0011 definitions and Timescale configuration and add 133 definitions from migrations 0012 through 0018. Migration 0019 retires the default tenant's bootstrap RTC grant. The seed guard permits that exact removal when 0019 is pending and still verifies all other protected seed values, including an operator-issued RTC grant.

The version 0020 profiles are preserved as `v0020*.json`. They were captured the same way with 20 migrations, in a temporary PostgreSQL 16.15 container from the cached TimescaleDB image, each database pinned to its Timescale version. The same procedure first reproduced the 0019 profiles byte for byte. The delta from `v0019` is exactly the 396 definitions of `message_idempotency_ledger` and its 32 partitions (33 relations, 264 columns, 33 primary-key constraints, 66 indexes), with no change to earlier definitions or the Timescale configuration. A database ledgered at 0019 by the previous migrator upgrades with one executed step and then passes `verify`.

The version 0022 profiles are preserved as `v0022*.json`. Migration 0021 adds the two `history_cleared_through_seq` columns and 0022 only rewrites data, so their delta from `v0020` is those 2 definitions.

The version 0023 profiles are preserved as `v0023*.json`; they are the previous `latest*.json`, the same procedure first reproduced them byte for byte. The delta from `v0023` to the current profiles is migrations 0024 through 0027: 147 definitions added (10 relations, 80 columns, 39 constraints, 18 indexes: `hook_config_versions`, `hook_deployment_summary`, the nine `plugin_*` registry tables, and `hook_order` plus `uq_hook_configs_platform_name` on `hook_configs`) and 41 removed (`capability_plugin_endpoints`, `capability_user_grants`, and the `version`, `priority`, `group_name`, `max_retries` and `error_policy` columns of `hook_configs`), with no change to the Timescale configuration. A database ledgered at 0023 by the previous migrator upgrades with four executed steps and then passes `verify`.

The 0023 profiles were captured the same way with all 23 migrations, in a temporary PostgreSQL 16.15 container from the cached TimescaleDB image, each database pinned to its Timescale version. The same procedure first reproduced the 0020 profiles byte for byte. The delta from `v0022` is exactly the 30 definitions of `tenant_client_policy` and `tenant_notice_outbox` (2 relations, 13 columns, 12 constraints, 3 indexes), with no changes to earlier objects or Timescale configuration.

Schema equality is **necessary, not sufficient**. Adoption also requires `--baseline-admission` naming an externally human-reviewed JSON document. `admission-evidence` outputs only `evidence` plus `approval: null`; there is no CLI approval or force command. It captures database name/OID/server endpoint, PostgreSQL/Timescale environment, complete logical schema SHA-256, exact migration file hashes, and these policy-sensitive seed states:

- `tenant_0`: presence, tenant ID, status and projection version;
- `capability_service_settings_1`: presence and current `global_enabled`;
- `rtc_tenant_0_wildcard`: presence, expiry and source/plan of grant `('0','*','rtc.*')`.

The trusted operator must review authoritative history/backup and desired seed policy, not merely copy the generated evidence. An independent review/change record supplies `approval.reviewer`, `approval.reference`, timezone-qualified ISO `approval.reviewed_at`, and `approval.seed_intents` with exactly those three keys. Every present row requires `preserve_present`; every absent row requires explicit `preserve_missing`. Keep the reviewed document in a protected operator-controlled location. Review identities/references are attestations verified by the organization's change-control process, **not cryptographic authentication**; a JSON hash provides integrity, not proof that a person really approved it. The tool never fabricates reviewer identity, signs its own approval, fills a missing seed, or assumes a deleted RTC wildcard should be restored.

During adoption, the three seed tables are locked against writers, then current schema/file hashes, database identity and seed values are compared again with the review. Stale evidence refuses adoption. The approval and its canonical JSON SHA-256 commit atomically with version 0001. Every subsequent ledger read validates audit structure/digest, the ledger's PK/CHECK constraints, column defaults/nullability, index validity, and absence of custom triggers/rules/RLS. It does not require live seed values to stay forever unchanged after adoption; authorized operational changes remain valid.

Pending migrations must also preserve the seed state they started with (or the human-approved adoption state). Important limitation: frozen **0007** inserts tenant `0` as active when absent. A `preserve_missing` tenant-0 waiver therefore **cannot safely pass this migration set**: the end-of-transaction guard detects the reinsert and rolls the whole batch back. A missing settings row or deleted RTC grant can be explicitly reviewed and remain absent; suspended tenants and `global_enabled=false` remain unchanged. Fixing a tenant-0-absent installation needs a separately reviewed corrective migration/import design, not a rewritten checksum, silent skipped step, or temporary automatic reactivation.

The earlier unshipped three-column prototype ledger is no longer accepted as equivalent to this audited format. Do not drop its history to bypass validation; an operator must verify its provenance and design an explicit schema/audit upgrade. No existing user database was automatically upgraded by this change.

The profile covers public tables/columns, types/defaults/nullability, PK/FK/check/unique constraints and validation state, indexes including predicates/validity, sequences (not their current position), views, functions, triggers, RLS policies, and Timescale hypertable/dimension/compression/policy configuration. Owners, object ACLs, comments, physical chunk count/OIDs, application rows and sequence positions are not structural equivalence. The seed admission and schema CREATE-ACL guard are separate checks; full business-row authorization and backup validation remain deployment requirements. Unrelated IM Server tables in the same public schema make baseline adoption fail; the tool must not silently adopt a mixed database.

To split a mixed database, admit a restored Core-only copy, never the shared original. Use `pg_dump`/`pg_restore` of the **server's** PostgreSQL major version (a newer `pg_restore` emits settings such as `transaction_timeout` that PostgreSQL 16 rejects). Dump the source excluding every IM Server table (the legacy list is `LEGACY_BUSINESS_TABLES` in `test_postgres.py`) **and the sequences those tables own**: excluding a table does not exclude its serial sequence, and a leftover sequence is refused as extra schema. Restore into a new database the TimescaleDB way (`CREATE EXTENSION timescaledb VERSION '<source version>'`, `timescaledb_pre_restore()`, `pg_restore`, `timescaledb_post_restore()`), then produce `admission-evidence` from the copy. Evidence or a review of the source is bound to its database identity and is rejected as stale for the copy. Extension-owned objects such as the IM Server's `pg_trgm` functions are outside the fingerprint; any other leftover object is refused.

Control/catalog queries use `pg_catalog,public,pg_temp`. While executing a trusted migration file, the path is `public,pg_temp`: PostgreSQL implicitly searches `pg_catalog` first, while unqualified CREATE statements still create objects in `public`, not the system catalog. The safe explicit path is restored immediately afterward. Explicit `pg_temp` last prevents temporary relation shadowing. Before any admission or SQL execution, PUBLIC/other-role CREATE grants on `public` are refused. Only the configured migrator and schema/database owners are trusted DDL actors; those administrative principals must themselves be protected. The tool does not revoke grants silently. Known schema shape is verified **before** running pending migrations, so extra public functions/triggers cannot execute first and only be discovered afterward. Stop writers and coordinate privileged DDL administrators throughout the maintenance window.

Reviewed environments currently are PostgreSQL major **16**, TimescaleDB **2.29.1** and **2.30.0**. Profiles were produced in an isolated real Timescale instance, not by regex parsing DDL or stubbing extension functions. Other versions fail closed until their real migration result is reviewed and added. Do not normalize away a schema difference merely to make a new profile pass.

### Historical message status ambiguity

The old standalone status patch mapped old recalled `6` to modern recalled `5` using recall history, but a modern deleted `6` may also have earlier recall history. Schema equality cannot establish whether that data patch was applied. Automatic admission and migration 0005 therefore reject any message status in `5,6,7,8`. They do not guess, relabel rows, or falsely stamp the patch complete. Databases with these values need an audited import/corrective migration backed by reliable historical evidence; no `--force-baseline` bypass is provided. Other rows are preserved, including trusted existing tenant data and unknown media owners.

### v48 is not yet a proven historical baseline

Read-only inspection on 2026-09-29 found the existing `flare2` on PostgreSQL **16.15** / TimescaleDB **2.29.1**, Core and IM Server tables mixed in public, no migration/version ledger, and no current `tenants.status` CHECK constraint. No authoritative v48 schema was found in this repository/history or that database's catalogs. Thus this tool does **not** claim “v48 to latest” acceptance. The tests prove that an arbitrary version-48 marker plus table existence is rejected and leaves the database untouched. Importing actual v48 remains blocked on an authoritative schema/history export and its data-provenance review.

2026-09-30 source rebuild: the v48 deployment was built from commit `c46ee33`. Its `deploy/init.sql` plus its six `deploy/patches`, replayed in an isolated PostgreSQL 16.15 instance with TimescaleDB 2.29.1 and 2.30.0, fingerprint exactly to the reviewed `baseline` profiles; `admission-evidence`, a fixture approval, `run` (7 executed), `verify` and a repeated `run` (0 executed) passed with unchanged row counts. The same layout with the v48-era IM Server tables in `public` was refused until split as described above. A read-only catalog export of one deployed v48 database matched the baseline objects and the Timescale hypertable/compression/job configuration exactly, but that database runs TimescaleDB **2.30.1**, which has no reviewed profile yet, so the tool fails closed there. This establishes the v48 *schema* shape only; data provenance (message statuses, seed intent) and the release gates below remain open.

### Remaining formal DEP-04 release gates

The local tool and isolated fixtures do **not** complete DEP-04. Formal acceptance remains blocked on all of the following:

- An authoritative real-v48 schema/history export and reviewed data provenance, including ambiguous message statuses and intentional seed removals. A version label or a newly constructed current-schema fixture is not historical evidence.
- A representative restored backup undergoing the approved data migration with before/after row reconciliation, interruption recovery and a rehearsed restore/rollback procedure. Transaction rollback tests do not prove recovery after a committed migration or a production-scale backup restore.
- Explicit production role/owner/object-ACL parity and least-privilege review. The current `public` CREATE guard prevents untrusted DDL, but the structural fingerprint intentionally does not certify all object ACLs or role memberships.
- Timescale job parity against the actual restored source, including job ownership, enabled state, schedules, configuration, retention/compression effects and behavior after restart. The current fixture fingerprint covers selected hypertable/policy settings, not every operational job property or historical execution effect.

These gates require an isolated copy plus an approved operator runbook; do not point tests at the existing `flare2` database or mark it migrated based on the fixture results.

## Developer reset is separate

`deploy/init.sql` is only the current destructive development snapshot. It clears the old Core ledger along with Core tables. It is never used by the migration command or read-only parity check. `make dev-reset` requires explicit connection configuration **and** `FLARE_ALLOW_DEV_RESET=1`; never set this for a production or shared business database. Fresh provisioning must use `make db-migrate`, not init.sql.

## Tests and acceptance

```sh
make test-migrations
```

The real PostgreSQL suite requires a **separate disposable TimescaleDB instance** and an account allowed to create test databases. It creates UUID-named databases, closes their connections, then deletes only those exact databases. It never uses FORCE or deletes an existing target database. Missing infrastructure fails rather than skips.

```sh
# Explicit PGHOST/PGPORT/PGUSER/PGDATABASE point to that isolated instance.
# PG_DUMP/PG_RESTORE (default: pg_dump/pg_restore on PATH) must match its major version.
FLARE_MIGRATE_TEST_DISPOSABLE=1 PYTHONDONTWRITEBYTECODE=1 \
  python3 -m unittest discover -s tools/flare-migrate -p test_postgres.py -v
```

Coverage: empty creation, idempotence with unchanged timestamps, human-approved older baseline preserving data, additive media ownership, Timescale 2.29.1/2.30.0, checksum drift, ledger holes, transaction rollback, concurrent migrator exclusion, missing constraints, post-ledger shape drift, ambiguous historical status refusal, development-snapshot parity and read-only verification. Added admission cases cover missing human approval, explicit missing-seed waivers, disabled-policy preservation, stale review, 0007 reactivation rollback, audit digest tampering, ledger PK/CHECK/default tampering, PUBLIC CREATE refusal and catalog-function shadowing. A mixed Core/IM Server case proves that neither fresh evidence nor an earlier Core-only review admits the shared schema, that a table-only `pg_dump` exclusion is still refused because of leftover serial sequences, and that the Core-only restored copy is admitted with its data intact while the source stays unledgered. Source-level tests also cover file ordering, symlink/FIFO refusal, immutable checksums, transaction escape rejection, admission binding and BIGINT fingerprint precision.

Initial pre-review local acceptance was 9 source tests and 12 real PostgreSQL cases; the audit-hardening suite had 19 source tests and 23 PostgreSQL cases, including an actual CLI evidence/admission round trip. Migration 0009 adds 2 source tests (every environment has `baseline`/`v0008`/`latest` profiles and each is accepted while an altered copy is refused; the `v0008` → `latest` difference is exactly the two columns and the unique index) and 3 PostgreSQL cases (a ledgered 0008 database holding duplicate operation-history rows upgrades to 0009 with the rows kept and later duplicates refused; an unledgered 0008-shape database is admitted and upgraded; a ledgered 0008 database whose columns and index were pre-built `CONCURRENTLY` upgrades to 0009, while an invalid index left by a failed build is refused until it is dropped and rebuilt): 21 and 26. These isolated checks are not v48 provenance acceptance or a production backup/restore rehearsal.

0010 local regression:22 source tests and27 real PG16/Timescale cases passed,
including a ledgered0009 upgrade preserving existing tenant data and repeated
migration preserving an empty credential watermark. The first run caught a
duplicate-table failure when adopting the current dev-reset snapshot;0010 now
uses idempotent CREATE under the unchanged strict reviewed-shape gate. For the
second run only this owned test instance disabled Timescale telemetry/background
execution to avoid DROP DATABASE cleanup being blocked by test background
connections; job configuration and both schema profiles still reproduced
exactly. All random test databases were removed. No installed/production data
or shared Podman VM was changed.

0011 local regression: 23 source tests passed (`python3 -m unittest test_unit`), including
`test_0011_adds_only_the_plugin_endpoint_table`. The real PostgreSQL suite now has 28 cases with
`test_0011_upgrades_ledgered_0010_and_keeps_existing_rows` (a ledgered 0010 database upgrades
with its rows kept, and the table refuses a wildcard tenant, an `unverified` flag inconsistent
with the declared operations and an empty authority). All 28 passed in the same PG16
TimescaleDB container, run from the host with the server's own PostgreSQL 16 `pg_dump` and
`pg_restore`. The mixed Core/IM Server case uses the legacy business table list
`LEGACY_BUSINESS_TABLES` (it includes `flare_role_bundle`). All test
databases were removed with the container.
