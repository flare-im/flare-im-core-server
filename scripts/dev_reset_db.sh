#!/usr/bin/env bash
# Deliberately destructive, development-only. Never called by installation.
# Drops and recreates one explicit database, then builds it from the single initial model
# (initial/roles.sql, initial/database.sql, flare-core-initialize). Requires psql 15+ (\getenv).
set -euo pipefail
repo_root="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
fail() { echo "FAIL: $*" >&2; exit 1; }
[[ "${FLARE_ALLOW_DEV_RESET:-}" == 1 ]] ||
  fail 'dev-reset deletes Core data; set FLARE_ALLOW_DEV_RESET=1 only for a disposable development database'
# Admin (superuser) connection, e.g. to the postgres database.
if [[ -n "${DATABASE_URL:-}" ]]; then
  export PGDATABASE="$DATABASE_URL"
fi
[[ -n "${PGDATABASE:-}" ]] || fail 'explicit admin DATABASE_URL or PGDATABASE is required'
db="${FLARE_CORE_INITIAL_DATABASE:-}"
[[ "$db" =~ ^[a-z_][a-z0-9_]{0,62}$ && "$db" != postgres && "$db" != template0 && "$db" != template1 ]] ||
  fail 'explicit FLARE_CORE_INITIAL_DATABASE (target database name) is required'
[[ -n "${FLARE_CORE_INITIAL_DATABASE_URL:-}" ]] ||
  fail 'FLARE_CORE_INITIAL_DATABASE_URL (core_initialize login to the target) is required'
[[ -n "${FLARE_CORE_INITIALIZE_PASSWORD:-}" && -n "${FLARE_CORE_RUNTIME_PASSWORD:-}" ]] ||
  fail 'FLARE_CORE_INITIALIZE_PASSWORD and FLARE_CORE_RUNTIME_PASSWORD are required for missing roles'

# Passwords come from the environment through \getenv: never on a command line or in output.
"${PSQL:-psql}" -X -q -v ON_ERROR_STOP=1 -v core_database="$db" <<SQL
\getenv core_initialize_password FLARE_CORE_INITIALIZE_PASSWORD
\getenv core_runtime_password FLARE_CORE_RUNTIME_PASSWORD
DROP DATABASE IF EXISTS :"core_database" WITH (FORCE);
-- initial/roles.sql attributes; existing roles are kept as they are.
SELECT format('CREATE ROLE %I LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS PASSWORD %L', name, password)
FROM (VALUES ('core_initialize', :'core_initialize_password'), ('core_runtime', :'core_runtime_password')) AS r(name, password)
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = r.name) \gexec
\i '$repo_root/initial/database.sql'
\connect :"core_database"
CREATE EXTENSION timescaledb;
SQL

if [[ -n "${FLARE_CORE_INITIALIZE_BIN:-}" ]]; then
  "$FLARE_CORE_INITIALIZE_BIN"
else
  (cd "$repo_root" && cargo run -q -p flare-core-initialize)
fi
echo "Core schema created. After the stack is up, project the development tenant with: make dev-tenant" >&2
