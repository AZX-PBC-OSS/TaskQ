-- Bootstrap the TaskQ database roles and a safe search_path.
--
-- Run as the administrative role that creates cluster roles:
--   psql -v ON_ERROR_STOP=1 -f examples/database_roles/bootstrap_roles_and_search_path.sql
--
-- Environment overrides (all optional):
--   TASKQ_SCHEMA_NAME      TaskQ schema (default: taskq)
--   TASKQ_OWNER_ROLE       NOLOGIN shared owner role (default: taskq_owner)
--   TASKQ_MIGRATION_ROLES  space-separated migration identities (default: taskq_migrate)
--   TASKQ_RUNTIME_ROLES    space-separated runtime roles (default: taskq_runtime)
--
-- The statements are idempotent. Roles that already exist, including managed
-- identity login roles, are left untouched apart from their search_path and
-- the migration roles' database CREATE grant. New login roles are created
-- without passwords; set credentials through your
-- cluster's managed identity, IAM, certificate, or DBA-managed password method.
\set ON_ERROR_STOP on

\getenv schema_name TASKQ_SCHEMA_NAME
\if :{?schema_name}
\else
\set schema_name taskq
\endif

\getenv owner_role TASKQ_OWNER_ROLE
\if :{?owner_role}
\else
\set owner_role taskq_owner
\endif

\getenv migration_roles TASKQ_MIGRATION_ROLES
\if :{?migration_roles}
\else
\set migration_roles taskq_migrate
\endif

\getenv runtime_roles TASKQ_RUNTIME_ROLES
\if :{?runtime_roles}
\else
\set runtime_roles taskq_runtime
\endif

SELECT format('CREATE ROLE %I NOLOGIN', :'owner_role')
 WHERE NOT EXISTS (
     SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = :'owner_role'
 )
\gexec

SELECT format('CREATE ROLE %I LOGIN', role_name)
  FROM regexp_split_to_table(:'migration_roles', '[[:space:]]+') AS roles(role_name)
 WHERE role_name <> ''
   AND NOT EXISTS (
       SELECT 1 FROM pg_catalog.pg_roles AS r WHERE r.rolname = roles.role_name
   )
 ORDER BY role_name
\gexec

-- The initial migration uses CREATE SCHEMA IF NOT EXISTS, which requires
-- database CREATE even when the shared-owner schema already exists.
SELECT format('GRANT CREATE ON DATABASE %I TO %I', current_database(), role_name)
  FROM regexp_split_to_table(:'migration_roles', '[[:space:]]+') AS roles(role_name)
 WHERE role_name <> ''
 ORDER BY role_name
\gexec

SELECT format('CREATE ROLE %I LOGIN', role_name)
  FROM regexp_split_to_table(:'runtime_roles', '[[:space:]]+') AS roles(role_name)
 WHERE role_name <> ''
   AND NOT EXISTS (
       SELECT 1 FROM pg_catalog.pg_roles AS r WHERE r.rolname = roles.role_name
   )
 ORDER BY role_name
\gexec

SELECT format('ALTER ROLE %I SET search_path = %I, public', role_name, :'schema_name')
  FROM (
        SELECT :'owner_role' AS role_name
        UNION ALL
        SELECT unnest(regexp_split_to_array(:'migration_roles', '[[:space:]]+'))
        UNION ALL
        SELECT unnest(regexp_split_to_array(:'runtime_roles', '[[:space:]]+'))
       ) AS roles(role_name)
 WHERE role_name <> ''
 ORDER BY role_name
\gexec
