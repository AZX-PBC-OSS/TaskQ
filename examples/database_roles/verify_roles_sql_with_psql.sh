#!/usr/bin/env bash
# Render the fail-closed verify baseline with `taskq roles sql` and run it
# through psql with ON_ERROR_STOP, so any finding exits non-zero.
#
# Environment:
#   TASKQ_SCHEMA_NAME             TaskQ schema; when unset in the shell taskq
#                                 resolves it from .env (default: taskq)
#   TASKQ_OWNER_ROLE              NOLOGIN shared owner role (default: taskq_owner)
#   TASKQ_MIGRATION_ROLES         space-separated migration identities (default: taskq_migrate)
#   TASKQ_RUNTIME_ROLES           space-separated runtime roles (default: taskq_runtime)
#   TASKQ_PG_DSN_DIRECT           direct Postgres DSN; falls back to TASKQ_PG_DSN
#   TASKQ_PG_CREDENTIAL_PROVIDER  unused here; psql reads its own connection settings
#
# The psql connection comes only from the exported shell environment:
# TASKQ_PG_DSN_DIRECT or TASKQ_PG_DSN selects `psql -d`, and with neither set
# psql uses its own libpq settings (PGSERVICE, PGHOST, PGDATABASE, .pgpass).
# This wrapper never reads DSNs from TaskQ's .env cascade, so it fails closed
# — exiting before `taskq` or `psql` runs — when no connection target is
# exported, rather than letting psql fall back to a default local database.
# For .env DSNs or --pg-credential-provider authentication, run
# verify_roles_baseline.sh, which resolves the connection like `taskq roles
# verify` does.
set -euo pipefail

owner_role="${TASKQ_OWNER_ROLE:-taskq_owner}"
migration_roles="${TASKQ_MIGRATION_ROLES:-taskq_migrate}"
runtime_roles="${TASKQ_RUNTIME_ROLES:-taskq_runtime}"

args=(roles sql --mode verify --owner-role "$owner_role")
if [[ -n "${TASKQ_SCHEMA_NAME:-}" ]]; then
  args+=(--schema "$TASKQ_SCHEMA_NAME")
fi

read -r -a migration_list <<< "$migration_roles"
for role in "${migration_list[@]}"; do
  args+=(--migration-role "$role")
done

read -r -a runtime_list <<< "$runtime_roles"
for role in "${runtime_list[@]}"; do
  args+=(--runtime-role "$role")
done

dsn="${TASKQ_PG_DSN_DIRECT:-${TASKQ_PG_DSN:-}}"
if [[ -z "$dsn" && -z "${PGSERVICE:-}" && -z "${PGHOST:-}" && -z "${PGDATABASE:-}" ]]; then
  {
    echo "${0##*/}: no connection target is exported in the shell; refusing to run."
    echo "This psql wrapper does not read DSNs from TaskQ's .env cascade."
    echo "Export TASKQ_PG_DSN_DIRECT or TASKQ_PG_DSN, or use psql's own"
    echo "PGSERVICE, PGHOST, or PGDATABASE (with .pgpass for passwords)."
    echo "For .env DSNs or credential-provider authentication, run"
    echo "verify_roles_baseline.sh instead."
  } >&2
  exit 1
fi
psql_args=(-X -v ON_ERROR_STOP=1)
if [[ -n "$dsn" ]]; then
  psql_args+=(-d "$dsn")
fi

taskq "${args[@]}" | psql "${psql_args[@]}"
