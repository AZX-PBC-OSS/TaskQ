#!/usr/bin/env bash
# Deployment job workflow for a narrowed runtime role.
#
# Apply the baseline before and after migrations so the shared-owner schema and
# every new object carry the narrowed grants, then verify fail-closed.
#
# Environment (all optional):
#   TASKQ_SCHEMA_NAME             TaskQ schema; when unset in the shell taskq
#                                 resolves it from .env (default: taskq)
#   TASKQ_OWNER_ROLE              NOLOGIN shared owner role (default: taskq_owner)
#   TASKQ_MIGRATION_ROLES         space-separated migration identities (default: taskq_migrate)
#   TASKQ_RUNTIME_ROLES           space-separated runtime roles (default: taskq_runtime)
#   TASKQ_ROLES_EXCLUDE_WORKFLOWS true to pass --exclude-workflows (default: true)
#   TASKQ_ROLES_EXCLUDE_LEADER    true to pass --exclude-leader (default: false)
#   TASKQ_PG_DSN_DIRECT           migration identity's direct DSN; falls back to TASKQ_PG_DSN
#   TASKQ_ROLES_PG_DSN_DIRECT     role administrator's direct DSN; defaults to the migration DSN
#   TASKQ_PG_CREDENTIAL_PROVIDER  migration identity's optional credential provider
#   TASKQ_ROLES_PG_CREDENTIAL_PROVIDER role admin provider; defaults to the migration provider
#
# The role-admin overrides are applied only when set; when unset, the child
# process keeps the caller's environment so taskq resolves the DSN and
# provider from the shell or .env, and no DSN ever appears in argv.
set -euo pipefail

owner_role="${TASKQ_OWNER_ROLE:-taskq_owner}"
migration_roles="${TASKQ_MIGRATION_ROLES:-taskq_migrate}"
runtime_roles="${TASKQ_RUNTIME_ROLES:-taskq_runtime}"
exclude_workflows="${TASKQ_ROLES_EXCLUDE_WORKFLOWS:-true}"
exclude_leader="${TASKQ_ROLES_EXCLUDE_LEADER:-false}"

role_args=(--owner-role "$owner_role")

read -r -a migration_list <<< "$migration_roles"
for role in "${migration_list[@]}"; do
  role_args+=(--migration-role "$role")
done

read -r -a runtime_list <<< "$runtime_roles"
for role in "${runtime_list[@]}"; do
  role_args+=(--runtime-role "$role")
done

if [[ -n "${TASKQ_SCHEMA_NAME:-}" ]]; then
  role_args+=(--schema "$TASKQ_SCHEMA_NAME")
fi

case "$exclude_workflows" in
  true)
    role_args+=(--exclude-workflows)
    ;;
  false)
    ;;
  *)
    printf 'TASKQ_ROLES_EXCLUDE_WORKFLOWS must be true or false\n' >&2
    exit 1
    ;;
esac

case "$exclude_leader" in
  true)
    role_args+=(--exclude-leader)
    ;;
  false)
    ;;
  *)
    printf 'TASKQ_ROLES_EXCLUDE_LEADER must be true or false\n' >&2
    exit 1
    ;;
esac

run_roles_command() {
  if [[ -n "${TASKQ_ROLES_PG_DSN_DIRECT:-}" && -n "${TASKQ_ROLES_PG_CREDENTIAL_PROVIDER:-}" ]]; then
    TASKQ_PG_DSN_DIRECT="$TASKQ_ROLES_PG_DSN_DIRECT" \
      TASKQ_PG_CREDENTIAL_PROVIDER="$TASKQ_ROLES_PG_CREDENTIAL_PROVIDER" \
      taskq "$@"
  elif [[ -n "${TASKQ_ROLES_PG_DSN_DIRECT:-}" ]]; then
    TASKQ_PG_DSN_DIRECT="$TASKQ_ROLES_PG_DSN_DIRECT" taskq "$@"
  elif [[ -n "${TASKQ_ROLES_PG_CREDENTIAL_PROVIDER:-}" ]]; then
    TASKQ_PG_CREDENTIAL_PROVIDER="$TASKQ_ROLES_PG_CREDENTIAL_PROVIDER" taskq "$@"
  else
    taskq "$@"
  fi
}

# The first apply creates a missing shared-owner schema and installs defaults
# before a least-privilege migration identity runs its first migration.
run_roles_command roles apply "${role_args[@]}"
taskq migrate up
run_roles_command roles apply "${role_args[@]}"
run_roles_command roles verify "${role_args[@]}"
