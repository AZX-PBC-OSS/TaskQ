#!/usr/bin/env bash
# Verify the TaskQ least-privilege role baseline and fail closed on findings.
#
# Environment (all optional):
#   TASKQ_SCHEMA_NAME             TaskQ schema; when unset in the shell taskq
#                                 resolves it from .env (default: taskq)
#   TASKQ_OWNER_ROLE              NOLOGIN shared owner role (default: taskq_owner)
#   TASKQ_MIGRATION_ROLES         space-separated migration identities (default: taskq_migrate)
#   TASKQ_RUNTIME_ROLES           space-separated runtime roles (default: taskq_runtime)
#   TASKQ_PG_DSN_DIRECT           direct Postgres DSN; taskq falls back to TASKQ_PG_DSN
#   TASKQ_PG_CREDENTIAL_PROVIDER  optional rotating credential provider reference
set -euo pipefail

owner_role="${TASKQ_OWNER_ROLE:-taskq_owner}"
migration_roles="${TASKQ_MIGRATION_ROLES:-taskq_migrate}"
runtime_roles="${TASKQ_RUNTIME_ROLES:-taskq_runtime}"

args=(roles verify --owner-role "$owner_role")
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

taskq "${args[@]}"
